namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// Runs work items <c>0 .. count-1</c> ahead of a consumer that takes their results in order, up to <c>window</c>
/// items at once and while the sizes of the items started and not yet taken stay within a budget (the item taken next
/// always starts). The window opens gradually (1, 2, 4, … items as results are taken), so a consumer that stops after
/// the first results has not paid for a full window. Results own resources: those never taken (the consumer stopped
/// early, or failed) are disposed when the window is.
/// </summary>
/// <remarks>
/// Two modes, chosen when the window is made. Blocking (<see cref="Take"/>): each item is work of a
/// <see cref="WorkGroup"/>, run by a helper of the pool, or by the consumer when it needs the item and no helper has
/// started it (it runs the items after it meanwhile): a consumer on a pool with no worker to spare still reads. Its
/// <c>start</c> is called with the blocking token and completes on the thread that calls it. Asynchronous
/// (<see cref="TakeAsync"/>): each item's task is started on the pool and awaited. Not thread-safe: one consumer
/// takes the items in order.
/// <para>
/// The items started and not yet taken are held in a ring of at most <c>window</c> slots (item <c>i</c> in slot
/// <c>i % slots</c>): its size does not follow the item count, so a source that finds its items as they are read
/// (<see cref="Grow"/> per item) costs nothing per item.
/// </para>
/// </remarks>
internal sealed class OrderedWindow<T> : IDisposable, IAsyncDisposable where T : class, IDisposable
{
    private readonly Func<int, CancellationToken, ValueTask<T>> _start;
    private readonly Func<int, long> _size;
    private readonly int _window;
    private readonly long _budget;
    private readonly bool _async;
    private readonly WorkGroup? _group;
    private readonly CancellationTokenSource _cancel;
    private Task<T>?[] _tasks;   // asynchronous: a ring of the items started and not yet taken
    private Work<T>?[] _work;    // blocking: the same
    private int _count;          // the items known (Grow adds to them)
    private int _next;           // the item taken next
    private int _started, _open = 1;
    private long _inFlight;
    private bool _disposed;

    /// <param name="count">The number of items (more may come: see <see cref="Grow"/>).</param>
    /// <param name="start">Item <c>i</c>: blocking, it completes on the thread that calls it; asynchronously, it runs on the pool.</param>
    /// <param name="window">The most items started and not yet taken.</param>
    /// <param name="size">The size of item <c>i</c> counted against <paramref name="budget"/>.</param>
    /// <param name="budget">The most size started and not yet taken (at least the next item always starts).</param>
    /// <param name="async">The mode: <see cref="TakeAsync"/> (true) or <see cref="Take"/> (false).</param>
    /// <param name="cancellationToken">Cancels the items not yet taken.</param>
    /// <param name="opened">The window starts fully open (for a consumer that takes every item) instead of opening gradually.</param>
    /// <param name="helpers">Blocking: the helpers of the pool at work at once (null: as the window allows).</param>
    public OrderedWindow(int count, Func<int, CancellationToken, ValueTask<T>> start, int window, Func<int, long> size, long budget, bool async,
        CancellationToken cancellationToken = default, bool opened = false, WorkBudget? helpers = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(window);
        _start = start;
        _size = size;
        _window = window;
        _budget = budget;
        _async = async;
        _cancel = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _count = count;
        int slots = Math.Min(window, count);
        _tasks = async ? new Task<T>?[slots] : [];
        _work = async ? [] : new Work<T>?[slots];
        if (!async) _group = new WorkGroup(helpers, units: true);
        if (opened) _open = window;
    }

    /// <summary>The item taken next.</summary>
    public int Next => _next;

    /// <summary>More items: <paramref name="count"/> in all (a source that finds its items as they are read); fewer change nothing.</summary>
    public void Grow(int count)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (count <= _count) return;
        _count = count;
        // The ring grows (doubling, up to the window) only while the window is wider than the items known.
        int slots = _async ? _tasks.Length : _work.Length;
        if (slots >= _window || slots >= count) return;
        int wider = (int)Math.Min(_window, Math.Max(count, 2L * slots));
        if (_async) _tasks = Widen(_tasks, wider, _next, _started);
        else _work = Widen(_work, wider, _next, _started);

        static TSlot[] Widen<TSlot>(TSlot[] ring, int slots, int from, int to)
        {
            var wider = new TSlot[slots];
            for (int i = from; i < to; i++) wider[i % slots] = ring[i % ring.Length];
            return wider;
        }
    }

    /// <summary>
    /// Blocking: starts the items up to the window's end and returns item <paramref name="index"/>'s result (the
    /// caller owns it from then on): made here when no helper has started it; its failure rethrown. Items are taken
    /// in order, each once.
    /// </summary>
    public T Take(int index)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_async) throw new InvalidOperationException("An asynchronous window is taken with TakeAsync.");
        CheckNext(index);
        StartUpTo(index);
        ref Work<T>? slot = ref _work[index % _work.Length];
        Work<T> work = slot!;
        slot = null;
        Taken(index);
        return _group!.Join(work, help: false); // an item after it, run meanwhile, would hold the consumer past it
    }

    /// <summary>
    /// Asynchronously: starts the items up to the window's end and hands over item <paramref name="index"/>'s task (the
    /// caller owns its result from then on). Items are taken in order, each once.
    /// </summary>
    public Task<T> TakeAsync(int index)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!_async) throw new InvalidOperationException("A blocking window is taken with Take.");
        CheckNext(index);
        StartUpTo(index);
        ref Task<T>? slot = ref _tasks[index % _tasks.Length];
        Task<T> task = slot!;
        slot = null;
        Taken(index);
        return task;
    }

    // The item asked for is the next one, and it exists.
    private void CheckNext(int index)
    {
        if (index < _next) throw new InvalidOperationException($"Item {index} was taken already.");
        if (index > _next) throw new InvalidOperationException($"Items are taken in order: item {_next} comes before item {index}.");
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(index, _count);
    }

    // Starts the items from the next to the window's end (at most the ring's slots ahead: the window is no wider).
    private void StartUpTo(int index)
    {
        for (; _started < _count && _started < index + _open
               && (_started == index || _inFlight + _size(_started) <= _budget); _started++)
        {
            _inFlight += _size(_started);
            int item = _started;
            CancellationToken token = _cancel.Token;
            if (_async) _tasks[item % _tasks.Length] = Task.Run(() => _start(item, token).AsTask(), token);
            else _work[item % _work.Length] = _group!.Fork(() => DualMode.Sync(_start(item, token)));
        }
    }

    private void Taken(int index)
    {
        _inFlight -= _size(index);
        _next = index + 1;
        _open = Math.Min(_window, 2 * _open);
    }

    /// <summary>
    /// Cancels the items not taken (blocking: those no one started never run), waits for them and disposes their results.
    /// An asynchronous window's items are waited for blocking here: an asynchronous consumer disposes it with
    /// <see cref="DisposeAsync"/>.
    /// </summary>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _cancel.Cancel();
        foreach (Task<T>? task in _tasks)
        {
            if (task is null) continue;
            ((Task)task).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
            if (task.IsCompletedSuccessfully) task.Result.Dispose();
        }
        foreach (Work<T>? work in _work)
        {
            if (work is null) continue;
            WorkGroup.Drop(work);
            if (work is { Ran: true, Failure: null }) work.Result.Dispose();
        }
        Array.Clear(_tasks);
        Array.Clear(_work);
        _cancel.Dispose();
    }

    /// <summary>
    /// As <see cref="Dispose"/>, an asynchronous window's items awaited (the consumer's thread is not held while a
    /// cancelled item ends); a blocking window is disposed at once, on this thread.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (!_async || _disposed)
        {
            Dispose();
            return;
        }
        _disposed = true;
        _cancel.Cancel();
        foreach (Task<T>? task in _tasks)
        {
            if (task is null) continue;
            await ((Task)task).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (task.IsCompletedSuccessfully) task.Result.Dispose();
        }
        Array.Clear(_tasks);
        _cancel.Dispose();
    }
}
