namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// Items run side by side ahead of one consumer, which forks them as it finds them (<see cref="Fork"/> while
/// <see cref="HasRoom"/>) and takes their results in the order it forked them (<see cref="TakeAsync"/>). The items are
/// work of a <see cref="WorkGroup"/>, however they are taken: the consumer runs the one it needs when no helper has
/// started it, and stopping early (<see cref="Dispose"/>) never waits for the pool. Not thread-safe: one consumer.
/// </summary>
/// <param name="window">The most items forked and not yet taken.</param>
/// <param name="threads">The threads at work at once, the consumer among them while it takes; null: as many as the window allows.</param>
/// <param name="help">
/// Whether the consumer runs later items while a helper runs the one it needs: for one after all of them, not the next
/// one soon (it is held past the moment that one is done).
/// </param>
/// <param name="opened">Whether the window starts fully open; else it opens gradually (1, 2, 4, … items as results are taken), so that a consumer that stops early pays little.</param>
/// <param name="dropped">Given the results never taken, to free what they hold.</param>
internal sealed class OrderedQueue<T>(int window, int? threads = null, bool help = false, bool opened = false, Action<T>? dropped = null) : IDisposable
{
    private readonly WorkGroup _group = new(threads is { } most ? new WorkBudget(most - 1) : null, joinersApart: true);
    private readonly Queue<Work<T>> _items = new();
    private int _open = opened ? window : 1;

    /// <summary>The items forked and not yet taken.</summary>
    public int Count => _items.Count;

    /// <summary>Whether another item may be forked now.</summary>
    public bool HasRoom => _items.Count < _open;

    /// <summary>Queues an item, which runs in any case: when the consumer stops before, its result is dropped.</summary>
    public void Fork(Func<T> body) => _items.Enqueue(_group.Fork(body));

    /// <summary>The result of the oldest item, its failure rethrown; with <paramref name="async"/> awaited when a helper is at it, else waited for.</summary>
    public ValueTask<T> TakeAsync(bool async)
    {
        Work<T> next = _items.Dequeue();
        _open = Math.Min(window, 2 * _open);
        return async ? _group.JoinAsync(next, help) : new(_group.Join(next, help));
    }

    /// <summary>Runs the items no helper has started and waits for the others, their results dropped, their failures too.</summary>
    public void Dispose()
    {
        while (_items.TryDequeue(out Work<T>? item))
        {
            _group.Wait(item, help: false);
            if (dropped is not null && item.Failure is null) dropped(item.Result);
        }
    }
}
