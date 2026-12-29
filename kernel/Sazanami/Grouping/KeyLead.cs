namespace Kaminari.Sazanami.Grouping;

/// <summary>
/// The key columns whose values alone tell the partition of a key (<see cref="KeyGroups.Partition(Span{int}, Span{int})"/>), for all tables that are merged with one another:
/// groups by those columns, and by any others with them, then have no key in two partitions. Decided once, before any of the tables has a key; until then, and where none is chosen, all columns tell it.
/// </summary>
internal sealed class KeyLead
{
    private readonly object _lock = new();
    private volatile bool _decided;

    /// <summary>The columns, by number; null: all of them.</summary>
    public int[]? Columns { get; private set; }

    public bool IsDecided => _decided;

    /// <summary>Has <paramref name="choose"/> choose them, unless someone did; from any thread.</summary>
    public void Decide(Func<int[]?> choose)
    {
        if (_decided) return;
        lock (_lock)
        {
            if (_decided) return;
            Columns = choose();
            _decided = true;
        }
    }
}
