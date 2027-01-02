using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// A count for each group of a table, of its rows or of the nulls of an input: in 32 bits for as long as all that was counted together fits in them, as no group's count can then be more;
/// before that is passed all counts are made 64 bits wide, once.
/// </summary>
/// <param name="isKept">Whether anyone reads the count of a group; else what all have together is known alone.</param>
/// <param name="most">The most that counts of 32 bits are to take together. (Tests pass it sooner.)</param>
internal sealed unsafe class GroupCounts(bool isKept = true, long most = uint.MaxValue) : IDisposable
{
    private readonly NativeArray<uint> _narrow = new();
    private readonly NativeArray<long> _wide = new();
    private bool _isWide;

    /// <summary>What was counted, of all groups together.</summary>
    public long Total { get; private set; }

    /// <summary>Counts the rows of a block to their groups.</summary>
    public void Add(int* groups, int rows)
    {
        Expect(rows);
        if (!isKept) return;
        if (_isWide) AggregateKernels.Count(groups, rows, _wide.Pointer);
        else AggregateKernels.Count(groups, rows, _narrow.Pointer);
    }

    /// <summary>Adds to the count of one group.</summary>
    public void Add(int group, long count)
    {
        Expect(count);
        if (!isKept) return;
        if (_isWide) _wide.At(group) += count;
        else _narrow.At(group) += (uint)count;
    }

    /// <summary>Counts the nulls of a block to the groups of their rows; <paramref name="groups"/> null: all to <paramref name="only"/>.</summary>
    public void AddNulls(in ColumnBlock block, int* groups, int only, BlockScratch scratch)
    {
        Expect(block.Length);
        if (!isKept) return;
        if (_isWide) AggregateKernels.CountNulls(block, groups, _wide.Pointer + only, scratch);
        else AggregateKernels.CountNulls(block, groups, _narrow.Pointer + only, scratch);
    }

    /// <summary>Adds the counts of the groups of another table from <paramref name="first"/> on to those of <paramref name="groups"/> here.</summary>
    public void Merge(GroupCounts other, ReadOnlySpan<int> groups, int first)
    {
        if (!isKept)
        {
            // (Of some of its groups at a time: about as many each as they have on average.)
            Expect(other._groups == 0 ? 0 : (long)((double)other.Total / other._groups * groups.Length));
            return;
        }
        if (!_isWide && !other._isWide)
        {
            long added = 0;
            foreach (uint count in other._narrow.AsSpan(first, groups.Length)) added += count;
            Expect(added);
            if (!_isWide)
            {
                for (int g = 0; g < groups.Length; g++) _narrow.At(groups[g]) += other._narrow.At(first + g);
                return;
            }
            Total -= added; // counted again below
        }
        Widen();
        for (int g = 0; g < groups.Length; g++)
        {
            long count = other.Of(first + g);
            _wide.At(groups[g]) += count;
            Total += count;
        }
    }

    private int _groups;

    private long Of(int group) => _isWide ? _wide.At(group) : _narrow.At(group);

    /// <summary>Counts of zero for the groups from <paramref name="from"/> to before <paramref name="to"/>.</summary>
    public void Grow(int from, int to)
    {
        _groups = to;
        if (!isKept) return;
        if (_isWide)
        {
            _wide.Grow(to, from);
            _wide.AsSpan(from, to - from).Clear();
            return;
        }
        _narrow.Grow(to, from);
        _narrow.AsSpan(from, to - from).Clear();
    }

    /// <summary>Room for the counts of so many groups, before the first.</summary>
    public void Reserve(int groups)
    {
        if (!isKept) return;
        if (_isWide) _wide.Reserve(groups);
        else _narrow.Reserve(groups);
    }

    /// <summary>Room for the counts of <paramref name="groups"/> groups, those of <paramref name="parts"/>, to be put there (<see cref="Put"/>).</summary>
    public void Reserve(int groups, IEnumerable<GroupCounts> parts)
    {
        foreach (GroupCounts part in parts) Total += part.Total;
        _isWide = Total > most;
        _groups = groups;
        Reserve(groups);
    }

    /// <summary>The counts of a part's groups, its <paramref name="count"/> first ones, as those of the groups from <paramref name="at"/> on; null: of zero each. Side by side with others.</summary>
    public void Put(GroupCounts? part, int count, int at)
    {
        if (!isKept) return;
        if (!_isWide)
        {
            // (A part's are as narrow: together they have no more than all.)
            if (part is null) _narrow.AsSpan(at, count).Clear();
            else if (!part._isWide) part._narrow.AsSpan(0, count).CopyTo(_narrow.AsSpan(at));
            else for (int g = 0; g < count; g++) _narrow.At(at + g) = (uint)part._wide.At(g);
            return;
        }
        for (int g = 0; g < count; g++) _wide.At(at + g) = part?.Of(g) ?? 0;
    }

    /// <summary>The counts of groups in another order, which may leave some out.</summary>
    public void Reorder(ReadOnlySpan<int> order)
    {
        if (!isKept) return;
        if (_isWide) _wide.Reorder(order);
        else _narrow.Reorder(order);
    }

    /// <summary>The counts of <paramref name="length"/> groups from <paramref name="start"/> on.</summary>
    public ReadOnlySpan<long> Read(int start, int length, BlockScratch scratch)
    {
        if (!isKept) throw new InvalidOperationException("Nobody was to read the counts of groups.");
        if (_isWide) return _wide.AsSpan(start, length);
        long* counts = scratch.RentPointer<long>(length);
        uint* own = _narrow.Pointer + start;
        for (int g = 0; g < length; g++) counts[g] = own[g];
        return new(counts, length);
    }

    /// <summary>Nothing counted, and no groups; the memory is kept.</summary>
    public void Clear() => (Total, _groups) = (0, 0);

    // Before as many more are counted.
    private void Expect(long more)
    {
        Total += more;
        if (isKept && Total > most) Widen();
    }

    private void Widen()
    {
        if (_isWide) return;
        _wide.Reserve(Math.Max(1, _narrow.Capacity));
        for (int g = 0; g < _groups; g++) _wide.At(g) = _narrow.At(g);
        _narrow.Dispose();
        _isWide = true;
    }

    public void Dispose()
    {
        _narrow.Dispose();
        _wide.Dispose();
    }
}
