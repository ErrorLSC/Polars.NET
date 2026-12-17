#pragma warning disable CS1591
using System.Diagnostics.CodeAnalysis;
using System.Collections;
using Polars.NET.Core.Data;
using Kaminari.Sazanami.Data.Mapping;

namespace Polars.CSharp.Linq;

/// <summary>
/// Lightweight, non-ref-struct enumerator for lazy row hydration within a partition DataFrame.
/// Avoids CS4013 yield/await boundary restrictions on ref structs.
/// </summary>
internal sealed class PolarsPartitionEnumerator<TElement>(ArrowBatchCursor<TElement> cursor, int offset, int count) : IEnumerator<TElement>
{
    private int _index = -1;
    private TElement? _current;

    public bool MoveNext()
    {
        int next = _index + 1;
        if (next < count)
        {
            _index = next;
            _current = cursor.ReadRow(offset + next);
            return true;
        }

        _current = default;
        return false;
    }

    public TElement Current => _current!;
    object? IEnumerator.Current => Current;
    public void Reset() { _index = -1; _current = default; }
    public void Dispose() { }
}

/// <summary>
/// The rows of all the groups of a lookup, group after group, and the one cursor its groups read their elements with.
/// </summary>
internal sealed class GroupedRows<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TElement>(DataFrame frame, NullFolding folding)
{
    private ArrowBatchCursor<TElement>? _cursor;
    private object? _lock;

    public DataFrame Frame => frame;

    public ArrowBatchCursor<TElement> Cursor =>
        LazyInitializer.EnsureInitialized(ref _cursor, ref _lock, () => DataFrameRowMapper<TElement>.CreateCursor(frame.Handle, folding));
}

/// <summary>
/// Represents a group of a lookup: a run of the rows of all its groups.
/// </summary>
public sealed class PolarsGrouping<TKey, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TElement> : IGrouping<TKey, TElement>, IReadOnlyList<TElement>
{
    private readonly GroupedRows<TElement> _rows;
    private readonly int _offset;
    private DataFrame? _frame;

    public TKey Key { get; }

    /// <summary>
    /// Gets the DataFrame of this group's rows (a slice of the rows of all the groups, made when first read).
    /// </summary>
    public DataFrame DataFrame => _frame ??= _rows.Frame.Slice(_offset, (ulong)Count);

    /// <summary>
    /// Gets the total number of elements in this group partition in O(1).
    /// </summary>
    public int Count { get; }

    public TElement this[int index]
    {
        get
        {
            if ((uint)index >= (uint)Count)
                throw new ArgumentOutOfRangeException(nameof(index), $"Index {index} is out of bounds for partition height {Count}.");
            return _rows.Cursor.ReadRow(_offset + index);
        }
    }

    internal PolarsGrouping(TKey key, GroupedRows<TElement> rows, int offset, int count)
    {
        Key = key;
        _rows = rows;
        _offset = offset;
        Count = count;
    }

    public IEnumerator<TElement> GetEnumerator() => new PolarsPartitionEnumerator<TElement>(_rows.Cursor, _offset, Count);

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}

/// <summary>
/// ILookup implementation backed by native Polars partitions. Groups enumerate in the order their keys first
/// appear; a null key forms a group of its own, as in LINQ to Objects.
/// </summary>
public sealed class PolarsLookup<TKey, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TElement> : ILookup<TKey, TElement>
{
    // Non-null keys, wrapped because Dictionary keys are constrained to notnull while TKey may be nullable.
    private readonly record struct NonNullKey(TKey Value);

    private sealed class NonNullKeyComparer(IEqualityComparer<TKey> inner) : IEqualityComparer<NonNullKey>
    {
        public bool Equals(NonNullKey x, NonNullKey y) => inner.Equals(x.Value, y.Value);
        public int GetHashCode(NonNullKey key) => inner.GetHashCode(key.Value!);
    }

    private readonly List<PolarsGrouping<TKey, TElement>> _ordered;
    private readonly Dictionary<NonNullKey, PolarsGrouping<TKey, TElement>> _groups;
    private readonly PolarsGrouping<TKey, TElement>? _nullGroup;

    internal PolarsLookup(List<PolarsGrouping<TKey, TElement>> groups, IEqualityComparer<TKey>? comparer)
    {
        _ordered = groups;
        _groups = new Dictionary<NonNullKey, PolarsGrouping<TKey, TElement>>(
            groups.Count,
            new NonNullKeyComparer(comparer ?? EqualityComparer<TKey>.Default));
        foreach (var group in groups)
        {
            if (group.Key is null) _nullGroup = group;
            else _groups[new NonNullKey(group.Key)] = group;
        }
    }

    public int Count => _ordered.Count;

    public IEnumerable<TElement> this[TKey key]
    {
        get
        {
            if (TryGetGroup(key, out var group))
            {
                return group;
            }

            return [];
        }
    }

    public bool Contains(TKey key) => TryGetGroup(key, out _);

    private bool TryGetGroup(TKey key, out PolarsGrouping<TKey, TElement> group)
    {
        if (key is null)
        {
            group = _nullGroup!;
            return _nullGroup is not null;
        }

        return _groups.TryGetValue(new NonNullKey(key), out group!);
    }

    /// <summary>
    /// Strongly-typed struct enumerator that enables foreach inference to PolarsGrouping.
    /// </summary>
    public List<PolarsGrouping<TKey, TElement>>.Enumerator GetEnumerator()
        => _ordered.GetEnumerator();

    IEnumerator<IGrouping<TKey, TElement>> IEnumerable<IGrouping<TKey, TElement>>.GetEnumerator()
        => _ordered.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator()
        => _ordered.GetEnumerator();
}
