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

    /// <summary>How many threads may start work now, as <see cref="HasFree"/> says whether one may.</summary>
    public int Free => Math.Max(0, max - Volatile.Read(ref _busy));

    /// <summary>Whether this thread holds a slot of this budget.</summary>
    public bool HeldHere => t_held is { } held && held.Contains(this);

    /// <summary>Counts a thread in, whether or not one is left (a thread that must not wait for one).</summary>
    public void Enter() => Raise(Interlocked.Increment(ref _busy));

    /// <summary>Counts a thread out; the slot it frees wakes a group waiting for one (see <see cref="Park"/>).</summary>
    public void Exit()
    {
        if (Interlocked.Decrement(ref _busy) < max && Volatile.Read(ref _parked) > 0) WakeOne();
    }

    // The groups whose helpers found no slot free while items of theirs waited, each queued once at a time and woken one
    // at a time as slots free up: groups of units first (a read's next unit, see WorkGroup's units), then the others,
    // each rank as it was refused. Without a wake a freed slot stayed empty until the next fork or join asked for help.
    private readonly object _parkedLock = new();
    private readonly Queue<WorkGroup> _unitsParked = new(), _othersParked = new();
    private int _parked, _unitsWaiting; // groups queued (both ranks; units)

    /// <summary>
    /// Whether a group of units waits for a slot (a hint): helpers of other groups make way for it between their items
    /// (see <see cref="WorkGroup"/>'s units).
    /// </summary>
    public bool UnitsWaiting => Volatile.Read(ref _unitsWaiting) > 0;

    /// <summary>The groups waiting for a slot (for tests).</summary>
    internal int GroupsWaiting => Volatile.Read(ref _parked);

    /// <summary>
    /// Queues a group refused a slot while items of its own wait, to be woken (<see cref="WorkGroup.Woken"/>) when a slot
    /// frees up. The caller queues it once at a time (it is not queued twice).
    /// </summary>
    /// <param name="group">The group.</param>
    /// <param name="recheck">
    /// Whether a slot may have freed up since the refusal (its <see cref="Exit"/> found no group queued to wake): one free
    /// now wakes a group. False for a helper that queues its group before it frees its own slot: that release wakes one.
    /// </param>
    internal void Park(WorkGroup group, bool recheck)
    {
        lock (_parkedLock)
        {
            if (group.Units)
            {
                _unitsParked.Enqueue(group);
                Volatile.Write(ref _unitsWaiting, _unitsParked.Count);
            }
            else _othersParked.Enqueue(group);
            Volatile.Write(ref _parked, _unitsParked.Count + _othersParked.Count);
        }
        if (recheck && HasFree) WakeOne();
    }

    // Wakes the first group queued that still has items waiting (units first); those without leave the queue.
    private void WakeOne()
    {
        while (true)
        {
            WorkGroup? group;
            lock (_parkedLock)
            {
                if (_unitsParked.TryDequeue(out group)) Volatile.Write(ref _unitsWaiting, _unitsParked.Count);
                else if (!_othersParked.TryDequeue(out group)) return;
                Volatile.Write(ref _parked, _unitsParked.Count + _othersParked.Count);
            }
            if (group.Woken()) return;
        }
    }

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
