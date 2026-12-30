using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Sazanami.Joining;

/// <summary>What a merge join gives for the rows of its left side.</summary>
internal enum MergeKind
{
    /// <summary>Each left row with each right row of its key.</summary>
    Inner,

    /// <summary>The same, and a left row without a match once, with -1 as its right row.</summary>
    Left,

    /// <summary>The left rows that have a match, once each.</summary>
    Semi,

    /// <summary>The left rows that have none.</summary>
    Anti,
}

/// <summary>Why a call of <see cref="MergePairs.Next"/> stopped. The first that holds, in the loop's order: no reason hides rows.</summary>
internal enum MergeStop
{
    /// <summary>The left batch is done (the state's left row is its length): the next left batch, against the same right rows.</summary>
    LeftEnd,

    /// <summary>The right window is done and no run is open: the next right rows, against the same left row.</summary>
    RightEnd,

    /// <summary>The pair buffers are full: the same call again, once they are taken.</summary>
    Full,

    /// <summary>
    /// The left row's key is that of the right rows from the state's right row to the end of the window, and more right
    /// rows may follow: nothing of it was paired. The caller copies those rows and the equal ones that follow them into
    /// one window and calls again with that as the whole run.
    /// </summary>
    RunAtEnd,

    /// <summary>The left row is not of the run that is the window (or the window is empty): on with the rows behind the run.</summary>
    RunDone,

    /// <summary>
    /// The left rows from the state's left row up to <see cref="MergeState.LeftEnd"/> each pair with every right row of the run at
    /// the state's right row (from it to the state's run end; of a whole run, with the whole window), and those pairs are many: none
    /// of them was written (pairs made before are in the buffers). The caller takes some of those left rows, one at least, with all
    /// of the run, tells the state (<see cref="MergeState.Took"/>) and calls again. Only where the caller asked for it.
    /// </summary>
    Product,
}

/// <summary>
/// Where a merge join stands in its left batch and its right window: what <see cref="MergePairs.Next"/> reads and writes,
/// so that a call goes on where the last one stopped, inside a run if need be. The caller owns one per join and tells it
/// of every new batch and window.
/// </summary>
internal struct MergeState
{
    /// <summary>The left row that is next.</summary>
    public int Left;

    /// <summary>The right row that is next; the first row of the run when one is known.</summary>
    public int Right;

    /// <summary>Where the run that starts at <see cref="Right"/> ends in the window; 0 while it is not known.</summary>
    public int RunEnd;

    /// <summary>How many rows of the run the left row was paired with already (a call stopped inside the run).</summary>
    public int Paired;

    /// <summary>At <see cref="MergeStop.Product"/>: the first left row behind <see cref="Left"/> that is not of its key. Written there alone, and not read by <see cref="MergePairs.Next"/>.</summary>
    public int LeftEnd;

    /// <summary>After <see cref="MergeStop.Product"/>: <paramref name="rows"/> left rows from <see cref="Left"/> on were taken with every row of the run.</summary>
    public void Took(int rows)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(rows, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(rows, LeftEnd - Left);
        Left += rows;
    }

    /// <summary>A new left batch: its row 0 is next. The right rows stay as they are, a run with them.</summary>
    public void NextLeft()
    {
        Left = 0;
        Paired = 0;
    }

    /// <summary>
    /// A new right window, read from row <paramref name="start"/> (the rows of a batch behind those that went into a
    /// run): no run is known in it.
    /// </summary>
    public void NextRight(int start = 0)
    {
        Right = start;
        RunEnd = 0;
        Paired = 0;
    }
}

/// <summary>
/// The key columns of one batch of a merge join's side, as <see cref="MergePairs"/> compares them: made once per batch
/// (the only managed objects of a batch). The arrays must outlive it. Rows are read by the addresses of the arrays' buffers, found
/// once here (<see cref="ArrowOrder.Columns"/>): the pins given for buffers that are not native memory must outlive it too.
/// </summary>
internal sealed class MergeKeys
{
    private readonly ArrowOrder.Column[] _columns;
    private readonly IArrowArray _first;

    /// <param name="keys">The batch's key columns, in the order of the keys.</param>
    /// <param name="plain">
    /// Whether one key of 32 or 64 bit whole numbers (dates, times, small decimals) without nulls may be read as plain
    /// numbers. Tests say no, to have the general comparison on the same rows.
    /// </param>
    /// <param name="pins">Holds the keys' buffers that are not native memory in place for as long as the keys are used; null: those are read through their arrays.</param>
    /// <exception cref="NotSupportedException">A key's values have no order (<see cref="ArrowOrder.CanOrder"/>).</exception>
    public MergeKeys(ReadOnlySpan<IArrowArray> keys, bool plain = true, Pins? pins = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(keys.Length, 1, nameof(keys));
        var columns = new OrderColumn[keys.Length];
        for (int k = 0; k < keys.Length; k++)
        {
            IArrowType type = keys[k].Data.DataType;
            if (!ArrowOrder.CanOrder(type))
                throw new NotSupportedException($"Values of type {type.Name} have no order here: key {k} cannot be merged. Join on it by hashing.");
            if (keys[k].Length != keys[0].Length) throw new ArgumentException($"Key {k} has {keys[k].Length} rows, key 0 has {keys[0].Length}.", nameof(keys));
            MayBeNull |= ArrowNulls.MayHold(keys[k]);
            columns[k] = new OrderColumn(keys[k]);
        }
        _columns = ArrowOrder.Columns(columns, pins);
        _first = keys[0];
        Length = _first.Length;
        if (plain && keys.Length == 1 && !MayBeNull)
        {
            Width = _first switch
            {
                Int32Array or Date32Array or Time32Array or Decimal32Array => 4,
                Int64Array or Date64Array or Time64Array or TimestampArray or DurationArray or Decimal64Array => 8,
                _ => 0,
            };
        }
    }

    /// <summary>
    /// Whether <see cref="RunStarts"/> compares the rows of every key in a loop of that key's own, many at a time; else some key takes
    /// a call for each pair of rows (16-bit floats, decimals of 32 bytes, dictionaries of such): slower than hashing the rows.
    /// </summary>
    public bool TiesAtOnce => _columns.All(static c => c.PairsAtOnce);

    /// <summary>Whether every key is read by the addresses of its buffers (<see cref="ArrowOrder.Columns"/>).</summary>
    internal bool ByAddress => _columns.All(static c => c.ByAddress);

    /// <summary>The rows of the batch.</summary>
    public int Length { get; }

    /// <summary>The number of keys.</summary>
    public int Count => _columns.Length;

    /// <summary>Whether some row may be null at some key.</summary>
    public bool MayBeNull { get; }

    /// <summary>The bytes of the one key's numbers when they are read plainly (4 or 8), else 0.</summary>
    internal int Width { get; }

    /// <summary>The Arrow type of key <paramref name="k"/>.</summary>
    internal IArrowType Type(int k) => _columns[k].FieldType;

    /// <summary>The one key's values (see <see cref="Width"/>).</summary>
    internal ReadOnlySpan<T> Numbers<T>() where T : unmanaged =>
        Length == 0 ? [] : MemoryMarshal.Cast<byte, T>(_first.Data.Buffers[1].Span).Slice(_first.Data.Offset, Length);

    /// <summary>Whether row <paramref name="row"/> is null at some key.</summary>
    internal bool IsNull(int row)
    {
        foreach (ArrowOrder.Column column in _columns)
        {
            if (column.IsNull(row)) return true;
        }
        return false;
    }

    /// <summary>How row <paramref name="a"/> compares with row <paramref name="b"/> of <paramref name="other"/> in <paramref name="order"/>.</summary>
    internal int Compare(int a, MergeKeys other, int b, SortKey[] order)
    {
        for (int k = 0; k < _columns.Length; k++)
        {
            int sign = ArrowOrder.Compare(_columns[k], a, other._columns[k], b, order[k]);
            if (sign != 0) return sign;
        }
        return 0;
    }

    /// <summary>
    /// The first row from <paramref name="from"/> on that does not sort before row <paramref name="row"/> of <paramref name="other"/>
    /// in <paramref name="order"/>; <see cref="Length"/> when every one does. Found by halving the rows, so it leans on their
    /// order, unlike all else here: where they are not in it, it is some row from <paramref name="from"/> to <see cref="Length"/>,
    /// never one outside, and found in as many steps. With <paramref name="behindTies"/> the first that sorts after that row.
    /// </summary>
    internal int Reach(int from, MergeKeys other, int row, SortKey[] order, bool behindTies = false)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)from, (uint)Length, nameof(from));
        int low = from, high = Length;
        while (low < high)
        {
            int middle = (int)(((uint)low + (uint)high) >> 1);
            if (Compare(middle, other, row, order) < (behindTies ? 1 : 0)) low = middle + 1;
            else high = middle;
        }
        return low;
    }

    /// <summary>Whether row <paramref name="a"/> ties with row <paramref name="b"/> of <paramref name="other"/> at every key (a null with a null).</summary>
    internal bool Ties(int a, MergeKeys other, int b)
    {
        for (int k = 0; k < _columns.Length; k++)
        {
            if (ArrowOrder.Compare(_columns[k], a, other._columns[k], b, default) != 0) return false;
        }
        return true;
    }

    /// <summary>
    /// How many leading rows of this batch have the key of row <paramref name="row"/> of <paramref name="run"/> (keys of
    /// the same types): how far a run that reached the end of its batch goes on in the next one. The whole batch: the
    /// run may go on in the one after it, also when the batch is empty.
    /// </summary>
    public int EqualPrefix(MergeKeys run, int row) => RunEnd(0, run, row);

    /// <summary>
    /// The first row from <paramref name="from"/> on that does not have the key of row <paramref name="row"/> of
    /// <paramref name="run"/> (keys of the same types; this batch itself may be the run's); <see cref="Length"/> when
    /// every one has it. Rows tie as a grouping takes them for one group: a null with a null, key by key, NaN with NaN,
    /// -0.0 with 0.0. Where the rows come group after group, that is where the group of that row ends.
    /// </summary>
    public int RunEnd(int from, MergeKeys run, int row)
    {
        MergePairs.SameTypes(this, run);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)from, (uint)Length, nameof(from));
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual((uint)row, (uint)run.Length, nameof(row));
        if (Width != 0 && Width == run.Width)
            return from + (Width == 4 ? Prefix(Numbers<int>()[from..], run.Numbers<int>()[row]) : Prefix(Numbers<long>()[from..], run.Numbers<long>()[row]));
        // The first rows one by one, against that row: most runs end soon. A run that goes on is followed by its neighbours, many
        // pairs at a time: it lasts as long as each row ties with the one above it.
        int n = from, soon = (int)Math.Min(Length, from + (long)RunEndSoon);
        while (n < soon && Ties(n, run, row)) n++;
        return n < soon ? n : RunEndFar(n);

        static int Prefix<T>(ReadOnlySpan<T> values, T value) where T : unmanaged, IEquatable<T>
        {
            int n = values.IndexOfAnyExcept(value);
            return n < 0 ? values.Length : n;
        }
    }

    /// <summary>The rows <see cref="RunEnd"/> compares one by one before it asks the keys about many pairs at a time.</summary>
    internal const int RunEndSoon = 8;

    // The first row from `from` on (not the batch's first) that does not tie with the row above it; Length without one.
    [SkipLocalsInit] // 1.5 KB a call, a call for a run that goes on: every word read is written first (Pairs clears those it gives)
    private int RunEndFar(int from)
    {
        int to = Length;
        Span<ulong> tied = stackalloc ulong[StartsAtOnce / 64], bad = stackalloc ulong[StartsAtOnce / 64], tie = stackalloc ulong[StartsAtOnce / 64];
        // Few pairs first, then more: a run that ends soon costs little.
        for (int most = 64; from < to; most = Math.Min(StartsAtOnce, most * 4))
        {
            int pairs = Math.Min(most, to - from), words = (pairs + 63) >> 6;
            Tied(from, pairs, tied, bad, tie);
            for (int w = 0; w < words; w++)
            {
                // (The bits past the last pair are clear: taken for a row that does not tie, it is one past them.)
                if (tied[w] != ulong.MaxValue) return Math.Min(to, from + (w << 6) + BitOperations.TrailingZeroCount(~tied[w]));
            }
            from += pairs;
        }
        return to;
    }

    /// <summary>The pairs of rows <see cref="RunStarts"/> asks the keys about at a time (64 bitmap words).</summary>
    private const int StartsAtOnce = 4096;

    /// <summary>
    /// Which of the <paramref name="n"/> rows from <paramref name="from"/> on do not have the key of the row above them, each the
    /// first of a run of equal keys: bit i of <paramref name="starts"/> for row from + i, the bits from n on cleared. Rows tie as in
    /// <see cref="RunEnd"/>, key by key, a bitmap word at a time. Row 0 of the batch has no row above it here: its bit is left
    /// clear, the caller's to set by the batch before (<see cref="Ties"/>). Nothing leans on the order of the rows.
    /// </summary>
    [SkipLocalsInit] // 1.5 KB a call, a call for a block of rows: every word read is written first (Pairs clears those it gives)
    public void RunStarts(int from, int n, Span<ulong> starts)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(from);
        ArgumentOutOfRangeException.ThrowIfNegative(n);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(n, Length - from, nameof(n));
        starts = starts[..((n + 63) >> 6)];
        if (n == 0) return;
        Span<ulong> tied = stackalloc ulong[StartsAtOnce / 64], bad = stackalloc ulong[StartsAtOnce / 64], tie = stackalloc ulong[StartsAtOnce / 64];
        int at = 0;
        if (from == 0)
        {
            // The first word apart: the pairs of the rows 1 to 63, a bit further up than they are given.
            int pairs = Math.Min(63, n - 1);
            starts[0] = 0;
            if (pairs > 0)
            {
                Tied(1, pairs, tied, bad, tie);
                starts[0] = (~tied[0] & ((1UL << pairs) - 1)) << 1;
            }
            at = 64;
        }
        for (; at < n; at += StartsAtOnce)
        {
            int pairs = Math.Min(StartsAtOnce, n - at), words = (pairs + 63) >> 6;
            Tied(from + at, pairs, tied, bad, tie);
            for (int w = 0; w < words; w++) starts[(at >> 6) + w] = ~tied[w];
        }
        // A pair that is not there does not tie: no start past the last row.
        if ((n & 63) != 0) starts[^1] &= (1UL << (n & 63)) - 1;
    }

    /// <summary>
    /// The first row of the run of equal keys the batch ends in, looked for from <paramref name="from"/> on: that row where the run begins
    /// there or before it. Rows tie as in <see cref="RunEnd"/>; from the last row back, so a short run costs little.
    /// </summary>
    public int LastRun(int from)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual((uint)from, (uint)Length, nameof(from));
        int row = Length - 1;
        for (int soon = 0; soon < RunEndSoon; soon++, row--)
        {
            if (row == from || !Ties(row, this, row - 1)) return row;
        }
        Span<ulong> starts = stackalloc ulong[StartsAtOnce / 64];
        // (The row at hand ties with the one below it; whether it starts the run is asked with those above it.)
        while (row > from)
        {
            int first = Math.Max(from + 1, row + 1 - StartsAtOnce), rows = row + 1 - first;
            Span<ulong> of = starts[..((rows + 63) >> 6)];
            RunStarts(first, rows, of);
            int word = of.LastIndexOfAnyExcept(0UL);
            if (word >= 0) return first + (word << 6) + BitOperations.Log2(of[word]);
            row = first - 1;
        }
        return from;
    }

    // The pairs of rows (r - 1, r), r from `first` on, that tie at every key: bit r - first.
    private void Tied(int first, int pairs, Span<ulong> tied, Span<ulong> bad, Span<ulong> tie)
    {
        if (Width == 8)
        {
            Equal(Numbers<long>(), first, pairs, tied);
            return;
        }
        if (Width == 4)
        {
            Equal(Numbers<int>(), first, pairs, tied);
            return;
        }
        int words = (pairs + 63) >> 6;
        for (int k = 0; k < _columns.Length; k++)
        {
            _columns[k].Pairs(first, pairs, default, bad, k == 0 ? tied : tie, ties: true);
            if (k == 0) continue;
            bool any = false;
            for (int w = 0; w < words; w++) any |= (tied[w] &= tie[w]) != 0;
            if (!any) return; // no pair left for later keys to tie
        }

        // One key of whole numbers without nulls: equal neighbours, a vector at a time (a vector's lanes divide a bitmap word).
        static void Equal<T>(ReadOnlySpan<T> values, int first, int pairs, Span<ulong> tied) where T : unmanaged, INumber<T>
        {
            tied[..((pairs + 63) >> 6)].Clear();
            ref T v = ref MemoryMarshal.GetReference(values);
            int j = 0;
            if (Vector256.IsHardwareAccelerated && Vector256<T>.IsSupported)
            {
                for (; j + Vector256<T>.Count <= pairs; j += Vector256<T>.Count)
                {
                    Vector256<T> x = Vector256.LoadUnsafe(ref v, (nuint)(first + j - 1)), y = Vector256.LoadUnsafe(ref v, (nuint)(first + j));
                    tied[j >> 6] |= (ulong)Vector256.ExtractMostSignificantBits(Vector256.Equals(x, y)) << (j & 63);
                }
            }
            else if (Vector128.IsHardwareAccelerated && Vector128<T>.IsSupported)
            {
                for (; j + Vector128<T>.Count <= pairs; j += Vector128<T>.Count)
                {
                    Vector128<T> x = Vector128.LoadUnsafe(ref v, (nuint)(first + j - 1)), y = Vector128.LoadUnsafe(ref v, (nuint)(first + j));
                    tied[j >> 6] |= (ulong)Vector128.ExtractMostSignificantBits(Vector128.Equals(x, y)) << (j & 63);
                }
            }
            for (; j < pairs; j++)
            {
                if (Unsafe.Add(ref v, first + j - 1) == Unsafe.Add(ref v, first + j)) tied[j >> 6] |= 1UL << (j & 63);
            }
        }
    }
}

/// <summary>
/// The merge of an equality join whose two sides come in the order of the join keys: for a left batch and a window of
/// right rows, the pairs of row numbers (left row, right row) that join, a buffer at a time, in the order of the left
/// rows, each left row's matches in the order of the right rows. Whoever joins takes the columns by those numbers.
/// </summary>
/// <remarks>
/// <para>
/// Both sides are read forwards only, a row at a time: a left row that sorts before the right row has no match, a right
/// row that sorts before the left row is passed, and at a tie the right rows of that key (a run) are paired with every
/// left row of it. Nothing is searched and nothing leans on the order: rows that are not in the order they are said to
/// have give wrong pairs, never a read outside a batch, and every call either moves a row on or stops with a reason
/// its caller answers with new rows.
/// </para>
/// <para>
/// A run that reaches the end of a window that more rows may follow is not paired (<see cref="MergeStop.RunAtEnd"/>):
/// the caller copies it and what follows of it (<see cref="MergeKeys.EqualPrefix"/>) into a window of its own and gives
/// that as the whole run. Semi and anti joins need no runs: one right row of the key decides.
/// </para>
/// <para>
/// Keys tie as they sort (<see cref="ArrowOrder"/>: NaN with NaN, -0.0 with 0.0). With nulls not equal, a left row
/// with a null at any key has no match, whatever it ties with: a null of a later key lies inside its group.
/// </para>
/// </remarks>
internal sealed class MergePairs
{
    private readonly SortKey[] _order;
    private readonly MergeKind _kind;
    private readonly bool _nullsEqual;

    /// <param name="order">Each key's direction and place of nulls, as both sides are sorted.</param>
    /// <param name="kind">What the join gives.</param>
    /// <param name="nullsEqual">Whether a null matches a null; else a row with a null key matches nothing.</param>
    public MergePairs(ReadOnlySpan<SortKey> order, MergeKind kind, bool nullsEqual)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(order.Length, 1, nameof(order));
        _order = [.. order];
        _kind = kind;
        _nullsEqual = nullsEqual;
    }

    /// <summary>What the join gives.</summary>
    public MergeKind Kind => _kind;

    /// <summary>Whether the pairs have right rows (inner and left joins); else only left rows are given.</summary>
    public bool HasRights => _kind is MergeKind.Inner or MergeKind.Left;

    /// <summary>
    /// Merges on from where <paramref name="state"/> stands until a batch, the window or the buffers end.
    /// </summary>
    /// <param name="left">The left batch's keys.</param>
    /// <param name="right">The right window's keys: a batch, or one run copied together.</param>
    /// <param name="wholeRun">
    /// Whether the window is exactly one run: left rows of its key are paired with all of it, and the first left row of
    /// another key stops the call (<see cref="MergeStop.RunDone"/>, the row not passed). The state's right row is not read.
    /// </param>
    /// <param name="moreRight">
    /// Whether right rows may follow the window (a batch): a run at its end is then reported, not paired. False once
    /// the right side is known to have ended. Not read for a whole run, nor by semi and anti joins.
    /// </param>
    /// <param name="state">Where the merge stands; updated.</param>
    /// <param name="lefts">The left row of each pair: never decreasing.</param>
    /// <param name="rights">
    /// The right row of each pair, in the window, or -1 for a left row without a match (left joins). At least as long as
    /// <paramref name="lefts"/> for inner and left joins; not written for semi and anti joins.
    /// </param>
    /// <param name="count">The pairs written.</param>
    /// <param name="runPairs">
    /// The pairs a run of right rows makes with the left rows of its key from which they are not written but reported
    /// (<see cref="MergeStop.Product"/>): the caller takes them as so many left rows by so many right rows. 0: never, every pair is
    /// written. Only joins that give right rows report, and only where a left row has none of its pairs written yet.
    /// </param>
    /// <param name="runRows">The right rows a run has at least to be reported so (short runs are never looked at for it).</param>
    /// <returns>Why the call stopped.</returns>
    public MergeStop Next(MergeKeys left, MergeKeys right, bool wholeRun, bool moreRight, ref MergeState state, Span<int> lefts, Span<int> rights, out int count,
        int runPairs = 0, int runRows = ProductFromRows)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(runPairs);
        ArgumentOutOfRangeException.ThrowIfLessThan(runRows, 1);
        SameTypes(left, right);
        if (left.Count != _order.Length) throw new ArgumentException($"The batch has {left.Count} keys, the order {_order.Length}.", nameof(left));
        bool pairs = HasRights, unmatched = _kind is MergeKind.Left or MergeKind.Anti;
        int room = Room(lefts, rights);
        int leftRows = left.Length, rightRows = right.Length;
        int l = state.Left, r = wholeRun ? 0 : state.Right, end = wholeRun ? rightRows : state.RunEnd, paired = state.Paired, n = 0;
        // A state of other batches must not read outside these.
        if ((uint)l > (uint)leftRows || (uint)r > (uint)rightRows || (uint)end > (uint)rightRows || (end != 0 && end <= r) || (uint)paired > (uint)(rightRows - r))
            throw new ArgumentException("The state is not of this left batch and right window (NextLeft, NextRight).", nameof(state));
        bool nullRule = !_nullsEqual && left.MayBeNull;
        bool plain = !wholeRun && _order.Length == 1 && left.Width != 0 && left.Width == right.Width;
        // (Taken once a call: a batch's values are found through its array each time they are asked for.)
        ReadOnlySpan<int> left4 = plain && left.Width == 4 ? left.Numbers<int>() : default, right4 = plain && left.Width == 4 ? right.Numbers<int>() : default;
        ReadOnlySpan<long> left8 = plain && left.Width == 8 ? left.Numbers<long>() : default, right8 = plain && left.Width == 8 ? right.Numbers<long>() : default;
        MergeStop stop;
        while (true)
        {
            // Plain numbers go on by themselves, up to a run that may go on behind the window or has no room in the buffers; the step below takes that.
            if (plain && end == 0 && paired == 0)
            {
                switch (left.Width, _order[0].Descending)
                {
                    case (4, false): Plain<int, Ascending>(left4, right4, _kind, moreRight, ref l, ref r, lefts, rights, ref n, runPairs); break;
                    case (4, true): Plain<int, Descending>(left4, right4, _kind, moreRight, ref l, ref r, lefts, rights, ref n, runPairs); break;
                    case (_, false): Plain<long, Ascending>(left8, right8, _kind, moreRight, ref l, ref r, lefts, rights, ref n, runPairs); break;
                    default: Plain<long, Descending>(left8, right8, _kind, moreRight, ref l, ref r, lefts, rights, ref n, runPairs); break;
                }
            }
            if (l == leftRows)
            {
                stop = MergeStop.LeftEnd;
                break;
            }
            if (r == rightRows)
            {
                stop = wholeRun ? MergeStop.RunDone : MergeStop.RightEnd;
                break;
            }
            int sign = left.Compare(l, right, r, _order);
            if (sign == 0 ? nullRule && left.IsNull(l) : sign < 0 && !wholeRun)
            {
                // No match for the left row.
                if (unmatched)
                {
                    if (n == room)
                    {
                        stop = MergeStop.Full;
                        break;
                    }
                    lefts[n] = l;
                    if (pairs) rights[n] = -1;
                    n++;
                }
                l++;
                paired = 0;
                continue;
            }
            if (sign != 0)
            {
                if (wholeRun)
                {
                    stop = MergeStop.RunDone;
                    break;
                }
                // The right row, or the run it starts (rows found equal to it one by one), is passed.
                r = end != 0 ? end : r + 1;
                end = 0;
                continue;
            }
            if (!pairs)
            {
                // One right row of the key decides; it stays for the next left row.
                if (_kind == MergeKind.Semi)
                {
                    if (n == room)
                    {
                        stop = MergeStop.Full;
                        break;
                    }
                    lefts[n++] = l;
                }
                l++;
                continue;
            }
            if (end == 0)
            {
                // The first rows one by one (most runs are short); one that goes on, by many pairs of neighbours at a time.
                int e = r + 1, soon = (int)Math.Min(rightRows, r + 1L + RunSoon);
                while (e < soon && right.Ties(r, right, e)) e++;
                if (e == soon && e < rightRows) e = right.RunEnd(e, right, r);
                if (e == rightRows && moreRight)
                {
                    stop = MergeStop.RunAtEnd;
                    break;
                }
                end = e;
            }
            if (runPairs > 0 && paired == 0 && end - r >= runRows)
            {
                // Many right rows: with enough left rows of the key the pairs are not written. One look at the left row that many
                // further on tells whether there may be (under order, the rows between tie as well); the run of left rows itself
                // is then found exactly, whatever their order.
                int run = end - r;
                long need = ((long)runPairs + run - 1) / run;
                if (leftRows - l >= need && (need == 1 || left.Ties(l + (int)need - 1, left, l)))
                {
                    int leftEnd = left.RunEnd(l + 1, left, l);
                    if (leftEnd - l >= need)
                    {
                        state.LeftEnd = leftEnd;
                        stop = MergeStop.Product;
                        break;
                    }
                }
            }
            int from = r + paired, take = Math.Min(end - from, room - n);
            lefts.Slice(n, take).Fill(l);
            Span<int> into = rights.Slice(n, take);
            for (int i = 0; i < into.Length; i++) into[i] = from + i;
            n += take;
            paired += take;
            if (r + paired < end)
            {
                stop = MergeStop.Full;
                break;
            }
            l++;
            paired = 0;
        }
        state.Left = l;
        state.Paired = paired;
        if (!wholeRun)
        {
            state.Right = r;
            state.RunEnd = end;
        }
        count = n;
        return stop;
    }

    /// <summary>The right rows a run has at least for its pairs to be reported instead of written (<see cref="MergeStop.Product"/>), unless the caller says another number.</summary>
    internal const int ProductFromRows = 16;

    // The rows of a run that are compared one by one before its end is looked for many pairs at a time.
    private const int RunSoon = 4;

    /// <summary>
    /// The left rows from the state's on once the right side has ended (after <see cref="MergeStop.RightEnd"/> of its
    /// last window, or <see cref="MergeStop.RunDone"/> of a run nothing follows): none has a match. Left joins give
    /// each with -1, anti joins give each; inner and semi joins give nothing, and their caller may as well stop.
    /// </summary>
    /// <param name="leftRows">The rows of the left batch.</param>
    /// <param name="state">Where the merge stands; its left row is updated.</param>
    /// <param name="lefts">The left rows.</param>
    /// <param name="rights">-1 for each (left joins); not written otherwise.</param>
    /// <param name="count">The rows written.</param>
    /// <returns><see cref="MergeStop.LeftEnd"/> or <see cref="MergeStop.Full"/>.</returns>
    public MergeStop Rest(int leftRows, ref MergeState state, Span<int> lefts, Span<int> rights, out int count)
    {
        int room = Room(lefts, rights);
        if ((uint)state.Left > (uint)leftRows) throw new ArgumentException("The state is not of this left batch (NextLeft).", nameof(state));
        count = 0;
        if (_kind is MergeKind.Inner or MergeKind.Semi)
        {
            state.Left = leftRows;
            return MergeStop.LeftEnd;
        }
        int n = Math.Min(leftRows - state.Left, room);
        for (int i = 0; i < n; i++) lefts[i] = state.Left + i;
        if (_kind == MergeKind.Left) rights[..n].Fill(-1);
        state.Left += n;
        count = n;
        return state.Left == leftRows ? MergeStop.LeftEnd : MergeStop.Full;
    }

    /// <summary>The pairs the buffers hold: at least one, or a call could stop without having moved.</summary>
    private int Room(Span<int> lefts, Span<int> rights)
    {
        if (lefts.Length == 0) throw new ArgumentException("The pairs need room.", nameof(lefts));
        if (HasRights && rights.Length < lefts.Length) throw new ArgumentException("Each left row needs a place for its right row.", nameof(rights));
        return lefts.Length;
    }

    /// <summary>Two sides' keys are compared value by value: they must be of the same types.</summary>
    internal static void SameTypes(MergeKeys left, MergeKeys right)
    {
        if (left.Count != right.Count) throw new ArgumentException($"The sides have {left.Count} and {right.Count} keys.", nameof(right));
        for (int k = 0; k < left.Count; k++)
        {
            if (left.Type(k).TypeId != right.Type(k).TypeId)
                throw new ArgumentException($"Key {k} is {left.Type(k).Name} on one side and {right.Type(k).Name} on the other.", nameof(right));
        }
    }

    /// <summary>
    /// The merge over one key of plain numbers without nulls (a loop of its own for each direction), as long as each left row's pairs have room: it
    /// stops in front of a run at the window's end that may go on, of one whose rows are more than the buffers have room
    /// for, of one whose pairs may be many enough not to be written (<paramref name="runPairs"/>: the left row that many pairs
    /// further on has the key too; the step that reports them looks closer), and at the end of a side or of the buffers. A loop of
    /// branches on purpose: measured faster than one without.
    /// </summary>
    private static void Plain<T, TWay>(ReadOnlySpan<T> leftKeys, ReadOnlySpan<T> rightKeys, MergeKind kind, bool moreRight, ref int left, ref int right,
        Span<int> lefts, Span<int> rights, ref int count, int runPairs)
        where T : unmanaged, IComparisonOperators<T, T, bool>
        where TWay : struct, IWay
    {
        int l = left, r = right, n = count;
        if (kind is MergeKind.Inner or MergeKind.Left)
        {
            bool unmatched = kind == MergeKind.Left;
            rights = rights[..lefts.Length];
            while (l < leftKeys.Length && r < rightKeys.Length && n < lefts.Length)
            {
                T a = leftKeys[l], b = rightKeys[r];
                if (TWay.Before(a, b))
                {
                    if (unmatched)
                    {
                        lefts[n] = l;
                        rights[n] = -1;
                        n++;
                    }
                    l++;
                }
                else if (TWay.Before(b, a)) r++;
                else
                {
                    int next = r + 1;
                    if (next < rightKeys.Length && rightKeys[next] == b)
                    {
                        // Several right rows of the key: each left row of it with all of them, as long as they have room. The right row
                        // stays the first of them, for the left rows of the key in the batch that follows.
                        int end = next + 1;
                        while (end < rightKeys.Length && rightKeys[end] == b) end++;
                        int run = end - r;
                        if (end == rightKeys.Length && moreRight || run > lefts.Length - n) break;
                        if (run >= ProductFromRows && runPairs != 0)
                        {
                            // (About the left rows that make the pairs many, found without a division or a call, which cost every key here:
                            // those of the power of two below the run's rows, up to twice what is needed, and one fewer at most where
                            // the pairs asked for are no power of two. The step that reports counts exactly.)
                            int need = Math.Max(1, runPairs >> BitOperations.Log2((uint)run));
                            if (need <= leftKeys.Length - l && leftKeys[l + need - 1] == b) break;
                        }
                        do
                        {
                            for (int i = 0; i < run; i++)
                            {
                                lefts[n + i] = l;
                                rights[n + i] = r + i;
                            }
                            n += run;
                            l++;
                        }
                        while (l < leftKeys.Length && run <= lefts.Length - n && leftKeys[l] == b);
                        // (More left rows of the key than room: the next look finds the run again, and leaves it to the step that stops inside one.)
                        if (l < leftKeys.Length && leftKeys[l] == b) break;
                        continue;
                    }
                    if (next == rightKeys.Length && moreRight) break;
                    // The one right row is that of every left row of the key: they follow each other, and need no other look.
                    do
                    {
                        lefts[n] = l;
                        rights[n] = r;
                        n++;
                        l++;
                    }
                    while (l < leftKeys.Length && n < lefts.Length && leftKeys[l] == b);
                }
            }
        }
        else
        {
            bool matched = kind == MergeKind.Semi;
            while (l < leftKeys.Length && r < rightKeys.Length && n < lefts.Length)
            {
                T a = leftKeys[l], b = rightKeys[r];
                if (TWay.Before(b, a)) r++;
                else
                {
                    if (a == b == matched) lefts[n++] = l;
                    l++;
                }
            }
        }
        left = l;
        right = r;
        count = n;
    }

    /// <summary>Which of two numbers comes first.</summary>
    private interface IWay
    {
        static abstract bool Before<T>(T a, T b) where T : unmanaged, IComparisonOperators<T, T, bool>;
    }

    private readonly struct Ascending : IWay
    {
        public static bool Before<T>(T a, T b) where T : unmanaged, IComparisonOperators<T, T, bool> => a < b;
    }

    private readonly struct Descending : IWay
    {
        public static bool Before<T>(T a, T b) where T : unmanaged, IComparisonOperators<T, T, bool> => a > b;
    }
}
