using System.Buffers.Binary;
using System.Collections;
using System.Numerics;

namespace Kaminari.Sazanami.Rows;

/// <summary>
/// A set of row numbers as sorted, disjoint, non-adjacent ranges (half-open: a range covers rows
/// <c>[Start, Start + Count)</c>). Immutable; the set operations merge in one pass over both operands. Readers take it
/// to select rows (a deletion vector is <c>FromIndices(deleted).Complement(rowCount)</c>), pruning produces it.
/// </summary>
public sealed class RowRanges : IReadOnlyList<(long Start, long Count)>, IEquatable<RowRanges>
{
    private readonly long[] _starts;
    private readonly long[] _ends;

    private RowRanges(long[] starts, long[] ends)
    {
        _starts = starts;
        _ends = ends;
        long rows = 0;
        for (int i = 0; i < starts.Length; i++) rows += ends[i] - starts[i];
        RowCount = rows;
    }

    /// <summary>No rows.</summary>
    public static RowRanges Empty { get; } = new([], []);

    /// <summary>Rows <c>[0, <paramref name="count"/>)</c>.</summary>
    public static RowRanges All(long count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        return count == 0 ? Empty : new([0], [count]);
    }

    /// <summary>The union of ranges given in any order (they may overlap or touch; empty ones are dropped).</summary>
    /// <exception cref="ArgumentOutOfRangeException">A range starts below 0, has a negative count, or ends past <see cref="long.MaxValue"/>.</exception>
    public static RowRanges Of(ReadOnlySpan<(long Start, long Count)> ranges)
    {
        // Given in order already (as readers that select rows make them), they are put together where they go: how many there will be is counted first.
        bool ordered = true;
        long last = -1, end = -1;
        int merged = 0;
        foreach (var (start, count) in ranges)
        {
            if (start < 0 || count < 0 || start > long.MaxValue - count)
                throw new ArgumentOutOfRangeException(nameof(ranges), $"[{start}, +{count}) is not a range of row numbers.");
            if (count == 0) continue;
            ordered &= start >= last;
            if (start > end) merged++;
            (last, end) = (start, Math.Max(end, start + count));
        }
        if (merged == 0) return Empty;
        if (ordered)
        {
            long[] starts = new long[merged], ends = new long[merged];
            int at = -1;
            foreach (var (start, count) in ranges)
            {
                if (count == 0) continue;
                if (at >= 0 && start <= ends[at]) ends[at] = Math.Max(ends[at], start + count);
                else (starts[++at], ends[at]) = (start, start + count);
            }
            return new(starts, ends);
        }
        var sorted = new (long Start, long End)[ranges.Length];
        int n = 0;
        foreach (var (start, count) in ranges)
        {
            if (count > 0) sorted[n++] = (start, start + count);
        }
        Array.Sort(sorted, 0, n);
        return Merge(sorted.AsSpan(0, n));
    }

    /// <summary>The rows at <paramref name="indices"/> (any order, repeats allowed).</summary>
    /// <exception cref="ArgumentOutOfRangeException">An index is negative.</exception>
    public static RowRanges FromIndices(ReadOnlySpan<long> indices)
    {
        long[] sorted = indices.ToArray();
        Array.Sort(sorted);
        if (sorted.Length > 0 && sorted[0] < 0) throw new ArgumentOutOfRangeException(nameof(indices), sorted[0], "Row numbers are not negative.");
        List<long> starts = [], ends = [];
        foreach (long row in sorted)
        {
            if (ends.Count > 0 && row <= ends[^1])
            {
                if (row == ends[^1]) ends[^1] = row + 1;
                continue;
            }
            starts.Add(row);
            ends.Add(row + 1);
        }
        return starts.Count == 0 ? Empty : new([.. starts], [.. ends]);
    }

    /// <summary>
    /// The rows whose bits are set in an LSB-first bitmap of <paramref name="count"/> bits (Arrow's layout), numbered
    /// from <paramref name="firstRow"/>.
    /// </summary>
    /// <exception cref="ArgumentException">The bitmap holds fewer than <paramref name="count"/> bits.</exception>
    public static RowRanges FromBits(ReadOnlySpan<byte> bitmap, long count, long firstRow = 0)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfNegative(firstRow);
        if (bitmap.Length < (count + 7) / 8) throw new ArgumentException($"The bitmap holds fewer than {count} bits.", nameof(bitmap));
        List<long> starts = [], ends = [];
        long at = 0;
        bool inside = false;
        Span<byte> eight = stackalloc byte[8];
        while (at < count)
        {
            // 64 bits from bit `at` (whole bytes; the tail of the last word is masked off).
            int byteAt = (int)(at >> 3), shift = (int)(at & 7);
            eight.Clear();
            bitmap.Slice(byteAt, Math.Min(8, bitmap.Length - byteAt)).CopyTo(eight);
            ulong word = BinaryPrimitives.ReadUInt64LittleEndian(eight) >> shift;
            int valid = (int)Math.Min(64 - shift, count - at);
            if (valid < 64) word &= (1UL << valid) - 1;
            int bit = 0;
            while (bit < valid)
            {
                // The next change: the next 1 when outside a run, the next 0 inside one.
                ulong look = (inside ? ~word : word) >> bit;
                if (bit > 0 || valid < 64) look &= valid - bit >= 64 ? ulong.MaxValue : (1UL << (valid - bit)) - 1;
                if (look == 0) break;
                bit += BitOperations.TrailingZeroCount(look);
                if (inside) ends.Add(firstRow + at + bit);
                else starts.Add(firstRow + at + bit);
                inside = !inside;
            }
            at += valid;
        }
        if (inside) ends.Add(firstRow + count);
        return starts.Count == 0 ? Empty : new([.. starts], [.. ends]);
    }

    private static RowRanges Merge(ReadOnlySpan<(long Start, long End)> sorted)
    {
        if (sorted.IsEmpty) return Empty;
        var starts = new long[sorted.Length];
        var ends = new long[sorted.Length];
        int n = 0;
        foreach (var (start, end) in sorted)
        {
            if (n > 0 && start <= ends[n - 1])
            {
                if (end > ends[n - 1]) ends[n - 1] = end;
                continue;
            }
            starts[n] = start;
            ends[n++] = end;
        }
        return n == sorted.Length ? new(starts, ends) : new(starts[..n], ends[..n]);
    }

    /// <summary>The number of ranges.</summary>
    public int Count => _starts.Length;

    /// <summary>The number of rows.</summary>
    public long RowCount { get; }

    /// <summary>Whether there are no rows.</summary>
    public bool IsEmpty => _starts.Length == 0;

    /// <summary>The <paramref name="index"/>th range.</summary>
    public (long Start, long Count) this[int index] => (_starts[index], _ends[index] - _starts[index]);

    /// <summary>The row after the last one of the <paramref name="index"/>th range.</summary>
    internal long EndOf(int index) => _ends[index];

    /// <summary>The row after the last one (0 when empty).</summary>
    public long End => _ends.Length == 0 ? 0 : _ends[^1];

    /// <summary>Whether <paramref name="row"/> is in the set.</summary>
    public bool Contains(long row)
    {
        int i = Array.BinarySearch(_starts, row);
        if (i >= 0) return true;
        i = ~i - 1;
        return i >= 0 && row < _ends[i];
    }

    /// <summary>Rows in either set.</summary>
    public RowRanges Union(RowRanges other)
    {
        ArgumentNullException.ThrowIfNull(other);
        var all = new (long, long)[Count + other.Count];
        int a = 0, b = 0, n = 0;
        while (a < Count || b < other.Count)
        {
            bool takeA = b == other.Count || a < Count && _starts[a] <= other._starts[b];
            all[n++] = takeA ? (_starts[a], _ends[a++]) : (other._starts[b], other._ends[b++]);
        }
        return Merge(all);
    }

    /// <summary>Rows in both sets.</summary>
    public RowRanges Intersect(RowRanges other)
    {
        ArgumentNullException.ThrowIfNull(other);
        List<long> starts = [], ends = [];
        int a = 0, b = 0;
        while (a < Count && b < other.Count)
        {
            long start = Math.Max(_starts[a], other._starts[b]), end = Math.Min(_ends[a], other._ends[b]);
            if (start < end)
            {
                starts.Add(start);
                ends.Add(end);
            }
            if (_ends[a] < other._ends[b]) a++;
            else b++;
        }
        return starts.Count == 0 ? Empty : new([.. starts], [.. ends]);
    }

    /// <summary>Rows in this set and not in <paramref name="other"/>.</summary>
    public RowRanges Except(RowRanges other)
    {
        ArgumentNullException.ThrowIfNull(other);
        return Intersect(other.Complement(Math.Max(End, other.End)));
    }

    /// <summary>The rows of <c>[0, <paramref name="count"/>)</c> not in this set.</summary>
    public RowRanges Complement(long count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        List<long> starts = [], ends = [];
        long at = 0;
        for (int i = 0; i < Count && at < count; i++)
        {
            if (_starts[i] > at)
            {
                starts.Add(at);
                ends.Add(Math.Min(_starts[i], count));
            }
            at = Math.Max(at, _ends[i]);
        }
        if (at < count)
        {
            starts.Add(at);
            ends.Add(count);
        }
        return starts.Count == 0 ? Empty : new([.. starts], [.. ends]);
    }

    /// <summary>
    /// The rows within <c>[<paramref name="start"/>, + <paramref name="count"/>)</c>, renumbered from 0: the ranges of
    /// the window found by two binary searches and copied once, at their size.
    /// </summary>
    public RowRanges Slice(long start, long count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        long end = start + count;
        int first = Array.BinarySearch(_ends, start);
        first = first < 0 ? ~first : first + 1;
        int last = Array.BinarySearch(_starts, end);
        last = last < 0 ? ~last : last;
        int n = last - first;
        if (n <= 0 || count == 0) return Empty;
        long[] starts = _starts.AsSpan(first, n).ToArray(), ends = _ends.AsSpan(first, n).ToArray();
        starts[0] = Math.Max(starts[0], start);
        ends[^1] = Math.Min(ends[^1], end);
        for (int i = 0; i < n; i++)
        {
            starts[i] -= start;
            ends[i] -= start;
        }
        return new(starts, ends);
    }

    /// <summary>
    /// The number of rows of the set within <c>[<paramref name="start"/>, + <paramref name="count"/>)</c>: two binary
    /// searches and a sum over the window's ranges, where <see cref="Slice"/> would copy them to count.
    /// </summary>
    public long CountWithin(long start, long count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        long end = start + count;
        int first = Array.BinarySearch(_ends, start);
        first = first < 0 ? ~first : first + 1;
        int last = Array.BinarySearch(_starts, end);
        last = last < 0 ? ~last : last;
        if (first >= last || count == 0) return 0;
        long rows = 0;
        for (int i = first; i < last; i++) rows += _ends[i] - _starts[i];
        return rows - Math.Max(0, start - _starts[first]) - Math.Max(0, _ends[last - 1] - end);
    }

    /// <summary>
    /// Sets in <paramref name="mask"/> (<see cref="Filters.Masks"/> layout) bit <paramref name="at"/> + i for each row
    /// <paramref name="start"/> + i of the set within <c>[<paramref name="start"/>, + <paramref name="count"/>)</c>,
    /// leaving the other bits as they are; returns how many rows it set. A binary search, then a bit range per range
    /// of the window: a reader's mask of the rows it selects among those it decoded, without copying the window's
    /// ranges as <see cref="Slice"/> would.
    /// </summary>
    /// <exception cref="ArgumentException">The mask holds fewer than <paramref name="at"/> + <paramref name="count"/> bits.</exception>
    public int ToMask(long start, int count, Span<ulong> mask, int at = 0)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfNegative(at);
        if ((long)mask.Length * 64 < (long)at + count) throw new ArgumentException($"The mask holds fewer than {(long)at + count} bits.", nameof(mask));
        long end = start + count;
        int i = Array.BinarySearch(_ends, start);
        int rows = 0;
        for (i = i < 0 ? ~i : i + 1; i < _starts.Length && _starts[i] < end; i++)
        {
            long from = Math.Max(_starts[i], start);
            int n = (int)(Math.Min(_ends[i], end) - from);
            Filters.Masks.SetRange(mask, at + (int)(from - start), n);
            rows += n;
        }
        return rows;
    }

    /// <summary>
    /// The first row of the set within <c>[<paramref name="start"/>, + <paramref name="count"/>)</c> and the row after its
    /// last one there, renumbered from <paramref name="start"/>; <c>(0, 0)</c> when none lies there. Two binary searches:
    /// where <see cref="Slice"/> would copy every range of the window only to tell whether it is empty or where it ends.
    /// </summary>
    public (long First, long End) Bounds(long start, long count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        long end = start + count;
        int first = Array.BinarySearch(_ends, start);
        first = first < 0 ? ~first : first + 1;
        if (first >= _starts.Length || _starts[first] >= end) return (0, 0);
        int last = Array.BinarySearch(_starts, end);
        last = (last < 0 ? ~last : last) - 1;
        return (Math.Max(_starts[first], start) - start, Math.Min(_ends[last], end) - start);
    }

    /// <summary>
    /// The blocks of <paramref name="size"/> rows of <c>[<paramref name="start"/>, + <paramref name="count"/>)</c> (the
    /// last one cut at <paramref name="count"/>) that hold a row of the set, as the rows they cover renumbered from
    /// <paramref name="start"/>: the row groups a reader decodes for the rows selected. When every block holds one (rows
    /// scattered across all of them) it costs a pass over the ranges in the window and nothing more.
    /// </summary>
    public RowRanges Blocks(long start, long count, long size)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(size);
        long end = start + count;
        int first = Array.BinarySearch(_ends, start);
        first = first < 0 ? ~first : first + 1;
        // First whether a block holds none: one inside a gap between the ranges (or before the first, after the last), a
        // gap shorter than a block never holding one (no division then: rows scattered over every block cost a compare).
        long after = start;
        bool gap = false;
        for (int i = first; i < _starts.Length && _starts[i] < end && !gap; i++)
        {
            gap = BlockWithin(after, Math.Max(_starts[i], start));
            after = Math.Min(_ends[i], end);
        }
        if (!gap && !BlockWithin(after, end)) return All(count);
        List<long> starts = [], ends = [];
        for (int i = first; i < _starts.Length && _starts[i] < end; i++)
        {
            long from = (Math.Max(_starts[i], start) - start) / size * size;
            long to = Math.Min(((Math.Min(_ends[i], end) - start - 1) / size + 1) * size, count);
            if (ends.Count > 0 && from <= ends[^1]) ends[^1] = Math.Max(ends[^1], to);
            else
            {
                starts.Add(from);
                ends.Add(to);
            }
        }
        return starts.Count == 0 ? Empty : new([.. starts], [.. ends]);

        // Whether a whole block (the last one cut at the window's end) lies within rows [from, to).
        bool BlockWithin(long from, long to)
        {
            if (to - from < Math.Min(size, end - from)) return false;
            long block = (from - start + size - 1) / size * size;
            return block < count && Math.Min(block + size, count) <= to - start;
        }
    }

    /// <summary>The first <paramref name="rows"/> rows of the set (all of them when it holds fewer).</summary>
    public RowRanges Take(long rows)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(rows);
        if (rows >= RowCount) return this;
        List<long> starts = [], ends = [];
        for (int i = 0; i < Count && rows > 0; i++)
        {
            long length = Math.Min(_ends[i] - _starts[i], rows);
            starts.Add(_starts[i]);
            ends.Add(_starts[i] + length);
            rows -= length;
        }
        return starts.Count == 0 ? Empty : new([.. starts], [.. ends]);
    }

    /// <summary>The last <paramref name="rows"/> rows of the set (all of them when it holds fewer).</summary>
    internal RowRanges TakeLast(long rows)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(rows);
        if (rows >= RowCount) return this;
        if (rows == 0) return Empty;
        int i = Count - 1;
        for (; rows > _ends[i] - _starts[i]; i--) rows -= _ends[i] - _starts[i];
        return new([_ends[i] - rows, .. _starts.AsSpan(i + 1)], [.. _ends.AsSpan(i)]);
    }

    /// <summary>The ranges, in order.</summary>
    public IEnumerator<(long Start, long Count)> GetEnumerator()
    {
        for (int i = 0; i < Count; i++) yield return this[i];
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <inheritdoc/>
    public bool Equals(RowRanges? other) =>
        other is not null && _starts.AsSpan().SequenceEqual(other._starts) && _ends.AsSpan().SequenceEqual(other._ends);

    /// <inheritdoc/>
    public override bool Equals(object? obj) => Equals(obj as RowRanges);

    /// <inheritdoc/>
    public override int GetHashCode()
    {
        var hash = new HashCode();
        for (int i = 0; i < Count; i++)
        {
            hash.Add(_starts[i]);
            hash.Add(_ends[i]);
        }
        return hash.ToHashCode();
    }

    /// <inheritdoc/>
    public override string ToString() =>
        "{" + string.Join(", ", this.Select(r => r.Count == 1 ? $"{r.Start}" : $"{r.Start}..{r.Start + r.Count - 1}")) + "}";
}
