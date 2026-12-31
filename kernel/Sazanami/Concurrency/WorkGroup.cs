using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// Work any thread may run, once — the thread pool's helpers and every thread that waits for it (the rayon way, scoped
/// to the group). <see cref="Fork{T}"/> queues an item, and a helper on the thread pool unless as many as may run at once
/// are queued already; a helper runs the group's oldest items not started yet while its budget has a thread for it; a thread that needs an item (<see cref="Join{T}"/>) runs
/// it itself when no one has started it, else runs the group's other items not started yet meanwhile, and only then
/// waits — for the thread running it. Work on the pool is help, never a dependency: a caller on a pool with no worker
/// to spare still finishes, on its own thread.
/// </summary>
/// <remarks>
/// An item's body is synchronous and runs to its end on the thread that started it: an await inside one would need a
/// worker of the pool to go on. Only threads waiting in this group run its items (never another group's: they may
/// hold its locks or state).
/// </remarks>
/// <param name="budget">The threads at work at once: a helper takes a slot while it runs items (never while it is
/// queued; none free, it leaves them to the others, and the group waits in the budget for the next slot freed, which
/// asks for a helper again), and a thread that joins counts itself while it runs an item (not while it waits; not again
/// when it holds a slot of the budget already, see <see cref="WorkBudget.Hold"/>). Null: no bound.</param>
/// <param name="ordered">
/// Whether its items are taken by their order (<see cref="Fork(Action, long)"/>), the lowest first, those of one order
/// as they were forked, instead of as they were forked. A consumer taking results in order (the units of a read) makes
/// the group ordered and forks each unit's items by the unit's number: helpers and waiting threads then do the unit it
/// waits for first, whatever the order the units' items were forked in (their reads done out of order).
/// </param>
/// <param name="units">
/// Whether its items are the units a consumer takes in turn (a read's window), each holding a slot while it works and
/// forking the finer items of other groups of the budget (its columns' decodes): waiting for a slot it is woken before
/// those, and their helpers make way for it between their items. Otherwise a helper draining the finer items keeps its
/// slot until they are all done, and the window's next unit, its helper refused, starts only when the consumer reaches it.
/// </param>
/// <param name="joinersApart">Whether the budget is the helpers' alone: a thread that joins runs items beside them, not counted.</param>
internal sealed class WorkGroup(WorkBudget? budget = null, bool ordered = false, bool units = false, bool joinersApart = false) : IThreadPoolWorkItem
{
    // Entries: an item and the run it was forked for (a reused item's entries of earlier runs never claim a later one).
    // Unordered, as forked; ordered, by order then as forked, under a lock.
    private readonly ConcurrentQueue<Entry> _queued = new();
    private readonly PriorityQueue<Entry, (long Order, long Forked)>? _ordered = ordered ? new() : null;
    private readonly object _orderedLock = new();
    private long _forkedOrdered; // ordered: the forks so far (ties of one order taken as forked)

    private readonly record struct Entry(Work Work, int Run)
    {
        public bool IsWaiting => Work.IsWaitingFor(Run);

        public bool TryClaim() => Work.TryClaimQueued(Run);
    }

    // The group this thread runs items of as one of its helpers (null: none; a joiner is not a helper).
    [ThreadStatic] private static WorkGroup? t_helping;

    /// <summary>Whether this thread is running an item as one of the group's helpers, not as a thread that joined it (for tests).</summary>
    public bool OnHelper => t_helping == this;
    private int _asked; // helpers queued to the pool that have not started
    private int _deferred; // helpers not queued because as many as may run were queued already: asked for as those start
    private int _waiting; // items queued that no thread has claimed yet
    private int _parked; // 1 while the group waits in its budget for a slot (queued there once at a time)

    /// <summary>Whether its items are units a consumer takes in turn (see the constructor).</summary>
    internal bool Units => units;

    /// <summary>
    /// Whether items wait that no thread has started yet (a hint: one may be claimed any moment). A thread free for
    /// other work does better to take one of them (its data then stays in the cache of the thread that decodes it).
    /// </summary>
    public bool HasWaiting => Volatile.Read(ref _waiting) > 0;

    // An item of the group was claimed: it waits no longer.
    internal void Claimed() => Interlocked.Decrement(ref _waiting);

    /// <summary>Queues <paramref name="body"/> for a helper; whoever joins it first when no helper has started it runs it.</summary>
    public Work<T> Fork<T>(Func<T> body) => Queue(new Work<T>(body), 0);

    /// <summary>Queues <paramref name="body"/> for a helper; whoever joins it first when no helper has started it runs it.</summary>
    public Work Fork(Action body) => Queue(new ActionWork(body), 0);

    /// <summary>
    /// Queues <paramref name="body"/> as <see cref="Fork(Action)"/> does, taken by <paramref name="order"/> in an ordered
    /// group (the lowest first; items of one order as forked); an unordered group takes it as forked.
    /// </summary>
    public Work Fork(Action body, long order) => Queue(new ActionWork(body), order);

    /// <summary>
    /// Queues an item of the caller's own (an object that is its work, made once and reused: nothing is allocated per
    /// fork). A new item, or one <see cref="Work.Reset"/> since its last run; whoever joins it first when no helper has
    /// started it runs it.
    /// </summary>
    /// <exception cref="InvalidOperationException">The item is forked already, running or done (not reset).</exception>
    public void Fork(Work work) => Queue(work, 0);

    private TWork Queue<TWork>(TWork work, long order) where TWork : Work
    {
        int run = work.Ready(this);
        Interlocked.Increment(ref _waiting);
        if (_ordered is { } ordered)
        {
            lock (_orderedLock)
            {
                PruneOrdered(ordered);
                ordered.Enqueue(new Entry(work, run), (order, _forkedOrdered++));
            }
        }
        else
        {
            Prune();
            _queued.Enqueue(new Entry(work, run));
        }
        Interlocked.Increment(ref _forked);
        AskForHelper();
        return work;
    }

    // Takes the next entry: the oldest, or (ordered) the lowest order's oldest.
    private bool TryDequeue(out Entry entry)
    {
        if (_ordered is not { } ordered) return _queued.TryDequeue(out entry);
        lock (_orderedLock) return ordered.TryDequeue(out entry, out _);
    }

    private bool QueueEmpty
    {
        get
        {
            if (_ordered is not { } ordered) return _queued.IsEmpty;
            lock (_orderedLock) return ordered.Count == 0;
        }
    }

    private int _forked;

    /// <summary>Whether the group takes its items by order (for tests).</summary>
    internal bool Ordered => _ordered is not null;

    /// <summary>The items forked so far (for tests).</summary>
    internal int Forked => Volatile.Read(ref _forked);

    /// <summary>The items in the queue, claimed or not (for tests).</summary>
    internal int Queued
    {
        get
        {
            if (_ordered is not { } ordered) return _queued.Count;
            lock (_orderedLock) return ordered.Count;
        }
    }

    // Lets go of the items at the head of the queue that a joiner claimed (it ran or dropped them itself): a joiner that
    // claims its own item leaves it queued, and while no helper finds a thread free to take items (the budget's threads
    // all busy, or none) nothing else takes them, so every item would stay queued, holding what its body holds, for as
    // long as the group lives. So do entries of a reused item from an earlier run (it is reset, or queued again behind).
    // An item taken from the head waiting (another thread took the one looked at meanwhile) goes back to the tail.
    private void Prune()
    {
        while (_queued.TryPeek(out Entry head) && !head.IsWaiting)
        {
            if (!_queued.TryDequeue(out Entry taken)) return;
            if (taken.IsWaiting)
            {
                _queued.Enqueue(taken);
                return;
            }
        }
    }

    // Prune's work for an ordered queue, under its lock. The head is the lowest order's oldest entry: the claimed ones
    // there leave. Claimed ones behind a waiting head (a joiner ran its item of a later order first) would stay until
    // every entry before them is taken: once the queue holds more than twice the items waiting (and a few), it is
    // built again of the waiting ones (each fork pays for the entries it brought).
    private void PruneOrdered(PriorityQueue<Entry, (long, long)> ordered)
    {
        while (ordered.TryPeek(out Entry head, out _) && !head.IsWaiting) ordered.Dequeue();
        if (ordered.Count <= 2 * Math.Max(Volatile.Read(ref _waiting), 8)) return;
        List<(Entry, (long, long))> waiting = [.. ordered.UnorderedItems.Where(static e => e.Element.IsWaiting)];
        ordered.Clear();
        ordered.EnqueueRange(waiting);
    }

    // Queues a helper unless as many as may run at once (the budget's threads; with none, a thread per CPU) are queued
    // already and have not started: those run the items queued meanwhile, and the helper not queued is deferred — asked
    // for by one of them as it starts, while items are left. So a helper per item, as before, but never more than that
    // many waiting in the pool's queue: a helper per item queued at once filled it with requests that find nothing to do
    // wherever callers run their items themselves (thousands, ahead of everyone else's work on a busy pool).
    private void AskForHelper()
    {
        int most = budget?.Max ?? Environment.ProcessorCount;
        for (int asked = Volatile.Read(ref _asked); asked < most; asked = Volatile.Read(ref _asked))
        {
            if (Interlocked.CompareExchange(ref _asked, asked + 1, asked) != asked) continue;
            ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false); // the group is the pool's work item: nothing allocated
            return;
        }
        Interlocked.Increment(ref _deferred);
    }

    // Takes a deferred helper's place (false: none deferred).
    private bool TakeDeferred()
    {
        for (int deferred = Volatile.Read(ref _deferred); deferred > 0; deferred = Volatile.Read(ref _deferred))
            if (Interlocked.CompareExchange(ref _deferred, deferred - 1, deferred) == deferred) return true;
        return false;
    }

    void IThreadPoolWorkItem.Execute() => Help();

    /// <summary>
    /// Its budget woke it: a slot freed up while it waited there. A helper is asked for while items wait (true); none
    /// wait (false), and the budget wakes another group.
    /// </summary>
    internal bool Woken()
    {
        Volatile.Write(ref _parked, 0);
        if (!HasWaiting) return false;
        AskForHelper();
        return true;
    }

    // Queues the group in its budget to be woken by the next slot freed, unless it is queued there already or no item
    // waits.
    private void Park(WorkBudget budget, bool recheck)
    {
        if (HasWaiting && Interlocked.Exchange(ref _parked, 1) == 0) budget.Park(this, recheck);
    }

    // A helper: the group's items not started yet, oldest first, while its slot is held (none free: left to the joiners
    // and the helpers already running, the group woken by the next slot freed). A helper of a group not of units makes
    // way for a group of units waiting for a slot between its items: it frees its slot for it, its own group queued for
    // the next one.
    private void Help()
    {
        Interlocked.Decrement(ref _asked);
        WorkBudget.Holding holding = default;
        // Only a slot this helper takes is one it can free (a thread holding one already runs the items in it).
        bool makesWay = !units && budget is not null && !budget.HeldHere;
        if (budget is not null && !budget.TryHold(out holding))
        {
            Park(budget, recheck: true);
            return;
        }
        bool madeWay = false;
        WorkGroup? outer = t_helping;
        t_helping = this;
        try
        {
            bool asked = false;
            while (TryDequeue(out Entry entry))
            {
                if (!entry.TryClaim()) continue;
                Work work = entry.Work;
                if (!asked)
                {
                    asked = true;
                    // A deferred one, while this one works; none needed once the queue is empty (the helpers queued
                    // when one was deferred run what comes until then).
                    if (TakeDeferred())
                    {
                        if (!QueueEmpty) AskForHelper();
                        else Volatile.Write(ref _deferred, 0);
                    }
                }
                work.Run();
                if (makesWay && budget!.UnitsWaiting)
                {
                    madeWay = true;
                    break;
                }
            }
        }
        finally
        {
            t_helping = outer;
            if (madeWay) Park(budget!, recheck: false); // before the slot is freed: its release wakes the units first
            holding.Dispose();
        }
    }

    // A joiner's run of an item it claimed: counted among the threads at work while it runs (not again when it holds a
    // slot of the budget already: it works for it as it is, a unit of a read decoding its columns, say).
    private void RunCounted(Work work)
    {
        using WorkBudget.Holding holding = joinersApart ? default : budget?.Hold() ?? default;
        work.Run();
    }

    // A joiner's run of the oldest item no one has started, counted while it runs (false: none left).
    private bool RunNextCounted()
    {
        while (TryDequeue(out Entry entry))
        {
            if (!entry.TryClaim()) continue;
            RunCounted(entry.Work);
            return true;
        }
        return false;
    }

    /// <summary>
    /// The item's result: run on this thread when no one has started it, else the group's other items run here
    /// meanwhile, oldest first (unless <paramref name="help"/> is false), then waited for; its failure rethrown.
    /// </summary>
    /// <param name="work">An item of this group.</param>
    /// <param name="help">
    /// Whether to run the group's other items while a helper runs this one. A consumer taking items in order passes
    /// false: an item after its own, run meanwhile, would hold it past the moment its own is done (the item it waits for
    /// has a thread at work either way).
    /// </param>
    public T Join<T>(Work<T> work, bool help = true)
    {
        Wait(work, help);
        return work.Result;
    }

    /// <summary>The item done (see <see cref="Join{T}"/>); its failure rethrown.</summary>
    public void Join(Work work, bool help = true)
    {
        Wait(work, help);
        work.ThrowIfFailed();
    }

    /// <summary>The item done (see <see cref="Join{T}"/>), its failure kept (not thrown).</summary>
    public void Wait(Work work, bool help = true)
    {
        if (work.TryClaim())
        {
            RunCounted(work);
            return;
        }
        while (help && !work.IsDone && RunNextCounted()) { }
        work.WaitDone();
    }

    /// <summary>
    /// Runs the item here, counted, when no one has started it (true); false when someone has (it may still be running).
    /// Its failure is kept, not thrown.
    /// </summary>
    public bool TryRun(Work work)
    {
        if (!work.TryClaim()) return false;
        RunCounted(work);
        return true;
    }

    /// <summary>
    /// The item done, its failure kept, the budget's threads never exceeded: run here when no one has started it and a
    /// thread of the budget is free, else waited for — a helper at work takes it next (helpers run the group's items until
    /// none is left), or a thread frees up for this one to run it. Never helps with other items.
    /// </summary>
    public void WaitWithin(Work work)
    {
        if (budget is null)
        {
            Wait(work, help: false);
            return;
        }
        while (!work.IsDone)
        {
            if (budget.TryHold(out WorkBudget.Holding holding))
            {
                bool claimed = false;
                try
                {
                    claimed = work.TryClaim();
                    if (claimed) work.Run();
                }
                finally
                {
                    holding.Dispose();
                }
                if (!claimed) work.WaitDone();
                return;
            }
            work.Done.Wait(1); // every thread of the budget at work: one takes this item or frees up
        }
    }

    /// <summary>
    /// The item done, its failure kept: the group's items run here oldest first — those before it, then it (unless a
    /// helper has started it) — then waited for. Where many callers wait for items of one group, each doing the oldest
    /// keeps the work on few things at once (their data in cache), as a single queue of tasks would; claiming one's own
    /// item first would spread it over every caller's.
    /// </summary>
    public void Drain(Work work)
    {
        while (!work.IsDone && RunNextCounted()) { }
        work.WaitDone();
    }

    /// <summary>
    /// For asynchronous callers: the item run on this thread when no one has started it, else awaited (never waited
    /// for blocking); its failure rethrown. With <paramref name="help"/> the group's other items are run here meanwhile,
    /// oldest first, before it is awaited.
    /// </summary>
    public async ValueTask<T> JoinAsync<T>(Work<T> work, bool help = false)
    {
        if (work.TryClaim()) RunCounted(work);
        else
        {
            while (help && !work.IsDone && RunNextCounted()) { }
            await work.Done.ConfigureAwait(false);
        }
        return work.Result;
    }

    /// <summary>For asynchronous callers: see <see cref="JoinAsync{T}"/>.</summary>
    public async ValueTask JoinAsync(Work work)
    {
        if (work.TryClaim()) RunCounted(work);
        else await work.Done.ConfigureAwait(false);
        work.ThrowIfFailed();
    }

    /// <summary>
    /// Lets an item go: never run when no one has started it (its result is never made), else waited for, its failure
    /// kept. Whether it ran is <see cref="Work.Ran"/>.
    /// </summary>
    public static void Drop(Work work)
    {
        if (work.TryClaim()) work.Skip();
        else work.WaitDone();
    }

    /// <summary>
    /// Runs <paramref name="body"/> for every index from <paramref name="fromInclusive"/> to <paramref name="toExclusive"/>:
    /// this thread takes the indices in turn, and helpers of the pool (<paramref name="maxDegreeOfParallelism"/> threads
    /// in all, asked for one at a time: each that starts asks for the next while indices are left) take them too while
    /// they last; returns once every index is done — waiting only for the indices running helpers took (a helper that
    /// starts late finds none and is not waited for). After a failure no index starts; the
    /// failure of the lowest index that failed is rethrown as thrown. The replacement of <c>Parallel.For</c>, whose
    /// caller waits for a queued task of its own at the end (a worker of the pool, unless the caller is one).
    /// </summary>
    public static void For(int fromInclusive, int toExclusive, int maxDegreeOfParallelism, Action<int> body) =>
        For<object?>(fromInclusive, toExclusive, maxDegreeOfParallelism, static () => null, (i, _) => body(i), static _ => { });

    /// <summary>
    /// <see cref="For(int, int, int, Action{int})"/> with a state of each thread at work: made by <paramref name="init"/>
    /// before its first index, handed to every index it runs, and to <paramref name="finish"/> after its last (also after
    /// a failure).
    /// </summary>
    public static void For<TLocal>(int fromInclusive, int toExclusive, int maxDegreeOfParallelism, Func<TLocal> init, Action<int, TLocal> body,
        Action<TLocal> finish)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxDegreeOfParallelism);
        int count = toExclusive - fromInclusive;
        if (count <= 0) return;
        var loop = new Loop<TLocal>(fromInclusive, toExclusive, Math.Min(maxDegreeOfParallelism, count) - 1, init, body, finish);
        loop.AskForHelper();
        loop.Run();
        loop.Close();
        loop.ThrowIfFailed();
    }

    /// <summary>
    /// Dual-mode <see cref="For(int, int, int, Action{int})"/> over <c>0 .. count-1</c>: with <paramref name="async"/>,
    /// <paramref name="body"/> awaited for up to <paramref name="maxDegreeOfParallelism"/> indices at once (no thread
    /// held while they wait); without, run blocking as <see cref="For(int, int, int, Action{int})"/> runs it (the body,
    /// told its mode by the caller, completes on the thread that calls it). After a failure no index starts, and
    /// (asynchronously) the bodies running are cancelled through their token; the failure of the lowest index that failed
    /// is rethrown.
    /// </summary>
    public static async ValueTask ForAsync(int count, int maxDegreeOfParallelism, Func<int, CancellationToken, ValueTask> body, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxDegreeOfParallelism);
        if (count <= 0) return;
        if (!async)
        {
            For(0, count, maxDegreeOfParallelism, i =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                DualMode.Sync(body(i, cancellationToken));
            });
            return;
        }
        using var failed = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        int next = -1, failedAt = int.MaxValue;
        Exception? failure = null;
        var lockObject = new object();
        await Task.WhenAll(Enumerable.Range(0, Math.Min(maxDegreeOfParallelism, count)).Select(_ => Worker())).ConfigureAwait(false);
        if (failure is not null) ExceptionDispatchInfo.Throw(failure);
        cancellationToken.ThrowIfCancellationRequested();

        async Task Worker()
        {
            for (int i; !failed.IsCancellationRequested && (i = Interlocked.Increment(ref next)) < count;)
            {
                try
                {
                    await body(i, failed.Token).ConfigureAwait(false);
                }
                catch (Exception e)
                {
                    bool first;
                    lock (lockObject)
                    {
                        // A body cancelled because another failed is not the failure.
                        first = (failure is null || e is not OperationCanceledException) && i < failedAt;
                        if (first) (failedAt, failure) = (i, e);
                    }
                    if (first && !failed.IsCancellationRequested) failed.Cancel();
                }
            }
        }
    }

    // One For: an index counter taken by the caller and its helpers; the helpers at work counted, so the caller waits
    // for those alone (a helper starting after the caller closed the loop does nothing). Helpers are asked for one at a
    // time: the loop asks for one, and each that starts asks for the next while indices are left, up to `helpers` in
    // all. A loop its caller ran through alone (a busy pool, a small loop) leaves at most one request in the pool's
    // queue, not one per helper it could have had; and that request, run late, holds no more than the closed loop (its
    // delegates let go).
    private sealed class Loop<TLocal>(int from, int to, int helpers, Func<TLocal> init, Action<int, TLocal> body, Action<TLocal> finish)
        : IThreadPoolWorkItem
    {
        private readonly object _gate = new();
        private int _next = from;
        private int _unasked = helpers;
        private int _helping;
        private bool _closed, _failed;
        private int _failedAt = int.MaxValue;
        private Exception? _failure;
        private readonly long _limit = NativeMemoryLedger.ThreadLimit; // of the caller's memory: its helpers keep to it too
        private Func<TLocal>? _init = init;
        private Action<int, TLocal>? _body = body;
        private Action<TLocal>? _finish = finish;

        // Queues a helper while the loop may still have one.
        public void AskForHelper()
        {
            if (Interlocked.Decrement(ref _unasked) >= 0) ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
        }

        void IThreadPoolWorkItem.Execute() => Help();

        private void Help()
        {
            lock (_gate)
            {
                if (_closed) return;
                _helping++;
            }
            try
            {
                if (!Volatile.Read(ref _failed) && Volatile.Read(ref _next) < to) AskForHelper(); // the next, while this one works
                using (NativeMemoryLedger.Limit(_limit)) Run();
            }
            finally
            {
                lock (_gate)
                {
                    if (--_helping == 0 && _closed) Monitor.PulseAll(_gate);
                }
            }
        }

        // The caller's run (before Close) and a helper's (counted: Close waits for it), so the delegates are still there.
        public void Run()
        {
            if (Volatile.Read(ref _failed) || Volatile.Read(ref _next) >= to) return;
            var (init, body, finish) = (_init!, _body!, _finish!);
            TLocal local = default!;
            bool made = false;
            try
            {
                local = init();
                made = true;
                for (int i; !Volatile.Read(ref _failed) && (i = Interlocked.Increment(ref _next) - 1) < to;)
                {
                    try
                    {
                        body(i, local);
                    }
                    catch (Exception e)
                    {
                        Failed(i, e);
                    }
                }
            }
            catch (Exception e)
            {
                Failed(-1, e); // init or finish failed: before any index
            }
            finally
            {
                if (made)
                {
                    try
                    {
                        finish(local);
                    }
                    catch (Exception e)
                    {
                        Failed(int.MaxValue - 1, e);
                    }
                }
            }
        }

        private void Failed(int index, Exception e)
        {
            lock (_gate)
            {
                if (index < _failedAt) (_failedAt, _failure) = (index, e);
                Volatile.Write(ref _failed, true);
            }
        }

        // No helper starts from now on; waits for those at work (running threads).
        public void Close()
        {
            lock (_gate)
            {
                _closed = true;
                while (_helping > 0) Monitor.Wait(_gate);
            }
            (_init, _body, _finish) = (null, null, null); // no one runs the loop now: a late helper holds nothing of the caller's
        }

        public void ThrowIfFailed()
        {
            if (_failure is { } failure) ExceptionDispatchInfo.Throw(failure);
        }
    }
}

/// <summary>
/// An item of a <see cref="WorkGroup"/>: claimed once, by a helper or a joiner, and run there. An item may be an object
/// of the caller's that is reused (<see cref="Reset"/>, then forked again): nothing is allocated per fork, and its
/// completion signal only when a thread must wait for another running it.
/// </summary>
/// <remarks>
/// A reset item is idle: no thread may claim it through an entry of an earlier run still in a group's queue (helpers
/// and joiners taking the oldest item claim only waiting items), until it is forked again; its owner may claim it
/// itself (<see cref="WorkGroup.TryRun"/>, <see cref="WorkGroup.Wait"/>, <see cref="RunOrWait"/>) without forking it.
/// </remarks>
internal abstract class Work
{
    // The state (the low two bits) and the run (the rest: counted up as the item is forked), one word: an entry of a
    // group's queue claims the item only for the run it was forked for.
    private const long Waiting = 0, Claimed = 1, Finished = 2, Idle = 3, StateBits = 3;
    private long _state = Idle; // new or reset: no entry claims it; Waiting once forked
    // The completion signal: null while no thread waits and the item is not done; Signalled once done; else the
    // TaskCompletionSource a thread waiting for the item made (completed as the item is done).
    private object? _signal;
    private static readonly object Signalled = new();

    protected abstract void Execute();

    /// <summary>The group that queued it, told when it is claimed (null: none).</summary>
    internal WorkGroup? Group;

    private long State => Volatile.Read(ref _state) & StateBits;

    // Forked into `group`: a new item, or a reset one (idle), waits to be claimed from now on, as its next run (returned).
    internal int Ready(WorkGroup group)
    {
        long current = Volatile.Read(ref _state);
        if ((current & StateBits) != Idle) throw new InvalidOperationException("Only a new item, or one reset since it was done, is forked: once a run.");
        Group = group; // before it waits: whoever claims it tells this group
        long run = ((current >> 2) + 1) & int.MaxValue; // counted round (an entry holds it as an int)
        if (Interlocked.CompareExchange(ref _state, run << 2 | Waiting, current) != current)
            throw new InvalidOperationException("An item is forked by one thread at a time.");
        return (int)run;
    }

    // A thread that needs this item: it may be idle (reset and never forked again: its owner runs it) or waiting.
    internal bool TryClaim()
    {
        long current = Volatile.Read(ref _state);
        long state = current & StateBits;
        if (state is not (Waiting or Idle) || Interlocked.CompareExchange(ref _state, (current & ~StateBits) | Claimed, current) != current) return false;
        if (state == Waiting) Group?.Claimed();
        return true;
    }

    // An entry of a queue: only the run it was forked for, waiting.
    internal bool TryClaimQueued(int run)
    {
        long waiting = (long)run << 2 | Waiting;
        if (Interlocked.CompareExchange(ref _state, (long)run << 2 | Claimed, waiting) != waiting) return false;
        Group?.Claimed();
        return true;
    }

    // Whether the run an entry was forked for waits to be claimed.
    internal bool IsWaitingFor(int run) => Volatile.Read(ref _state) == ((long)run << 2 | Waiting);

    /// <summary>Whether the item is done (run, failed or dropped).</summary>
    public bool IsDone => State == Finished;

    /// <summary>Whether the item waits to be claimed (forked: a new or reset one, idle, waits for no one).</summary>
    internal bool IsWaiting => State == Waiting;

    /// <summary>Whether it ran (it was not dropped before it started).</summary>
    public bool Ran { get; private set; }

    /// <summary>Its failure, once done (null: none).</summary>
    public Exception? Failure { get; private set; }

    /// <summary>Completes (successfully) when the item is done, whatever its outcome (a task made only when it is not done yet).</summary>
    internal Task Done
    {
        get
        {
            object? signal = Volatile.Read(ref _signal);
            if (signal is null)
            {
                var made = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                signal = Interlocked.CompareExchange(ref _signal, made, null) ?? made;
            }
            return signal == Signalled ? Task.CompletedTask : ((TaskCompletionSource)signal).Task;
        }
    }

    internal void Run()
    {
        try
        {
            Ran = true;
            Execute();
        }
        catch (Exception e)
        {
            Failure = e;
        }
        finally
        {
            Finish();
        }
    }

    internal void Skip() => Finish();

    // Done: the signal first (a thread that made one meanwhile is woken below; one that finds it signalled returns),
    // then the state (a thread that sees it done finds the signal set: nothing of this run is written after it but the
    // waking of a waiter, whose task is its own), then the waiter woken.
    private void Finish()
    {
        object? waiting = Interlocked.Exchange(ref _signal, Signalled);
        Volatile.Write(ref _state, (Volatile.Read(ref _state) & ~StateBits) | Finished);
        (waiting as TaskCompletionSource)?.TrySetResult();
    }

    // Waits for the thread running it (it was claimed: someone is).
    internal void WaitDone()
    {
        if (!IsDone) Done.GetAwaiter().GetResult();
    }

    internal void ThrowIfFailed()
    {
        if (Failure is { } failure) ExceptionDispatchInfo.Throw(failure);
    }

    /// <summary>
    /// The item done, outside any group's help: run on this thread when no one has claimed it (forked or not), else
    /// waited for; its failure rethrown. For an owner that forks an item only sometimes.
    /// </summary>
    public void RunOrWait()
    {
        if (TryClaim()) Run();
        else WaitDone();
        ThrowIfFailed();
    }

    /// <summary>
    /// Makes an item that is done ready for another run (idle: forked again, or run by its owner): its failure and
    /// signal forgotten. An entry of the last run still in a group's queue never claims it.
    /// </summary>
    /// <exception cref="InvalidOperationException">The item is not done.</exception>
    public void Reset()
    {
        // Signalled but not yet marked done: the thread that ran it is between the two (a waiter that found the signal
        // set returned at once).
        SpinWait spin = default;
        while (State == Claimed && Volatile.Read(ref _signal) == Signalled) spin.SpinOnce();
        long current = Volatile.Read(ref _state);
        if ((current & StateBits) != Finished) throw new InvalidOperationException("Only an item that is done is reset.");
        Failure = null;
        Ran = false;
        _signal = null;
        Group = null;
        Volatile.Write(ref _state, (current & ~StateBits) | Idle);
    }
}

/// <summary>An item that makes a result.</summary>
internal sealed class Work<T>(Func<T> body) : Work
{
    protected override void Execute() => Result = body();

    /// <summary>The result once done; its failure rethrown.</summary>
    internal T Result
    {
        get
        {
            ThrowIfFailed();
            if (!Ran) throw new InvalidOperationException("The work was dropped before it ran: it has no result.");
            return field;
        }
        private set;
    } = default!;
}

internal sealed class ActionWork(Action body) : Work
{
    protected override void Execute() => body();
}
