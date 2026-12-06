namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// The threads a piece of work may keep busy: the workers running (counted while they run) and the helpers that take
/// work ahead of them, at most <see cref="Max"/> together. A thread counts once however many items it runs: it holds a
/// slot (<see cref="Hold"/>, <see cref="TryHold"/>) for as long as it works for the budget, and what it runs meanwhile
/// is not counted again.
/// </summary>
internal sealed class WorkBudget(int max)
{
    // The budgets this thread holds a slot of, the latest last (a thread may work for several: a read inside another's).
    [ThreadStatic] private static List<WorkBudget>? t_held;

    private int _busy, _peak;

    public int Max => max;

    /// <summary>The most threads counted at once (for tests).</summary>
    public int Peak => Volatile.Read(ref _peak);

    /// <summary>Whether a slot is left now (a hint: another thread may take it before this one does).</summary>
    public bool HasFree => Volatile.Read(ref _busy) < max;

    /// <summary>Whether this thread holds a slot of this budget.</summary>
    public bool HeldHere => t_held is { } held && held.Contains(this);

    /// <summary>Counts a thread in, whether or not one is left (a thread that must not wait for one).</summary>
    public void Enter() => Raise(Interlocked.Increment(ref _busy));

    public void Exit() => Interlocked.Decrement(ref _busy);

    /// <summary>Takes a thread for a helper when one is left.</summary>
    public bool TryEnter()
    {
        while (true)
        {
            int busy = Volatile.Read(ref _busy);
            if (busy >= max) return false;
            if (Interlocked.CompareExchange(ref _busy, busy + 1, busy) == busy)
            {
                Raise(busy + 1);
                return true;
            }
        }
    }

    /// <summary>
    /// A slot for this thread until the holding is disposed: nothing when it holds one already, else counted in whether
    /// or not one is left (see <see cref="Enter"/>).
    /// </summary>
    public Holding Hold()
    {
        if (HeldHere) return default;
        Enter();
        return Mark();
    }

    /// <summary>A slot for this thread when it holds one already or one is left (false: none, nothing held).</summary>
    public bool TryHold(out Holding holding)
    {
        holding = default;
        if (HeldHere) return true;
        if (!TryEnter()) return false;
        holding = Mark();
        return true;
    }

    private Holding Mark()
    {
        (t_held ??= []).Add(this);
        return new Holding(this);
    }

    private void Release()
    {
        List<WorkBudget> held = t_held!;
        held.RemoveAt(held.LastIndexOf(this));
        Exit();
    }

    private void Raise(int now)
    {
        int seen;
        while (now > (seen = Volatile.Read(ref _peak)) && Interlocked.CompareExchange(ref _peak, now, seen) != seen) { }
    }

    /// <summary>A slot held by this thread (none when it held one already); disposed on the thread that took it.</summary>
    public readonly struct Holding(WorkBudget? budget) : IDisposable
    {
        public void Dispose() => budget?.Release();
    }
}
