using System.Runtime.ExceptionServices;

namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// Work that any thread may do, once: a helper runs it when it claims it first (<see cref="TryClaim"/>, then
/// <see cref="Run"/>); the thread that needs the result calls <see cref="Complete"/>, which runs it there when no
/// helper took it, or waits for the helper that did, and rethrows its failure. Nothing is allocated per run: the work
/// is the pool's work item itself, and its completion signal is made only when a thread must wait for a helper.
/// </summary>
internal abstract class ClaimedWork : IThreadPoolWorkItem
{
    // The state (the low two bits: 0 waiting, 1 running, 2 done) and the run (the rest: counted up as the work is
    // reset), one word: a helper claims only the run it was queued for (work its owner runs alone stays its owner's).
    private long _state;
    private const long StateBits = 3;
    // The completion signal: null while no thread waits and the work is not done; Signalled once done; else the event
    // the thread waiting for a helper made (set as the work is done).
    private object? _signal;
    private static readonly object Signalled = new();
    private Exception? _error;
    // The budget of the helpers this work is queued for as the pool's item, and whether they took its thread before
    // they were queued (Help) or take it as they start (Offer); changed only while no such helper waits to start.
    private WorkBudget? _helpers;
    private bool _taken;
    private int _pending; // helpers queued as the pool's item that have not read the two above yet
    private long _queuedFor = -1; // the last run queued for a helper

    /// <summary>The work itself; its exception is kept for <see cref="Complete"/>.</summary>
    protected abstract void Execute();

    /// <summary>Runs after <see cref="Execute"/>, whatever its outcome, before the work counts as done.</summary>
    protected virtual void Finally() { }

    private long State => Volatile.Read(ref _state) & StateBits;

    /// <summary>Claims the work's current run (waiting) for this thread.</summary>
    public bool TryClaim()
    {
        long current = Volatile.Read(ref _state);
        return (current & StateBits) == 0 && Interlocked.CompareExchange(ref _state, current | 1, current) == current;
    }

    // A helper: only the run it was queued for (one queued later reads the later run).
    private bool TryClaimQueued()
    {
        long waiting = Volatile.Read(ref _queuedFor) << 2;
        return Interlocked.CompareExchange(ref _state, waiting | 1, waiting) == waiting;
    }

    /// <summary>Whether the work is done (by whoever ran it); <see cref="Complete"/> then returns at once.</summary>
    public bool IsDone => State == 2;

    /// <summary>Runs the work (once claimed).</summary>
    public void Run()
    {
        try
        {
            Execute();
        }
        catch (Exception e)
        {
            _error = e;
        }
        finally
        {
            Finally();
            Finish();
        }
    }

    // Done: the signal first (a thread that made an event meanwhile is woken below; one that finds it signalled
    // returns), then the state (a thread that sees it done finds the signal set: nothing of this run is written after
    // it but the waking of a waiter, whose event is its own), then the waiter woken.
    private void Finish()
    {
        object? waiting = Interlocked.Exchange(ref _signal, Signalled);
        Volatile.Write(ref _state, (Volatile.Read(ref _state) & ~StateBits) | 2);
        (waiting as ManualResetEventSlim)?.Set();
    }

    /// <summary>The work done: by this thread when no helper took it, else when the helper is done; its failure rethrown.</summary>
    public void Complete()
    {
        Wait();
        if (_error is { } e) ExceptionDispatchInfo.Throw(e);
    }

    /// <summary>The work done (by this thread when no helper took it), its failure kept: before its buffers are let go.</summary>
    public void Wait()
    {
        if (TryClaim())
        {
            Run();
            return;
        }
        if (IsDone) return;
        // A helper runs it: an event to wait on, unless it finished meanwhile. Not disposed: it never makes a kernel
        // handle (waited for through its own spinning and monitor), and the helper may still be setting it.
        var made = new ManualResetEventSlim(false);
        object? prior = Interlocked.CompareExchange(ref _signal, made, null);
        if (prior is null) made.Wait();
        else if (prior is ManualResetEventSlim other) other.Wait(); // another thread waits too
    }

    /// <summary>The work let go: never run when no helper took it yet, else waited for (before its buffers go).</summary>
    public void Drop()
    {
        if (TryClaim()) Finish();
        else Wait();
    }

    /// <summary>
    /// Makes work that is done (or was never queued) ready to run again, for reuse, as its next run: called once its
    /// new state is set (a helper queued for the new run may claim it from then on; one of an earlier run never does).
    /// </summary>
    protected void Reset()
    {
        // Signalled but not yet marked done: the thread that ran it is between the two (a waiter that found the signal
        // set returned at once).
        SpinWait spin = default;
        while (State == 1 && Volatile.Read(ref _signal) == Signalled) spin.SpinOnce();
        long current = Volatile.Read(ref _state);
        if ((current & StateBits) == 1) throw new InvalidOperationException("Work is reset while it runs.");
        _error = null;
        _signal = null;
        Volatile.Write(ref _state, ((current >> 2) + 1) << 2);
    }

    /// <summary>
    /// Queues the work for a helper on the thread pool that runs it when, as it starts, no one has claimed it and
    /// <paramref name="budget"/> has a thread left, which it holds while it runs; else it leaves the work to whoever
    /// needs it. The thread is taken when the helper starts, never while it is queued.
    /// </summary>
    public void Offer(WorkBudget budget) => Queue(budget, taken: false);

    /// <summary>Queues the work for a helper on the thread pool, which holds a thread of <paramref name="budget"/> (taken by the caller) while it runs.</summary>
    public void Help(WorkBudget budget) => Queue(budget, taken: true);

    // The work is the pool's item (nothing allocated) when every helper of it still waiting to start was queued the
    // same way, within the same budget: each takes or gives back its thread as it says. Queued otherwise meanwhile (work
    // reused by another owner before an earlier helper started), a helper of its own carries the way (allocated).
    // Only the owner queues: never two at once.
    private void Queue(WorkBudget budget, bool taken)
    {
        Volatile.Write(ref _queuedFor, Volatile.Read(ref _state) >> 2);
        if (Volatile.Read(ref _pending) == 0) (_helpers, _taken) = (budget, taken);
        else if (_helpers != budget || _taken != taken)
        {
            ThreadPool.UnsafeQueueUserWorkItem(static state => state.Work.RunAsHelper(state.Budget, state.Taken), (Work: this, Budget: budget, Taken: taken),
                preferLocal: false);
            return;
        }
        Interlocked.Increment(ref _pending);
        ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
    }

    void IThreadPoolWorkItem.Execute()
    {
        (WorkBudget budget, bool taken) = (_helpers!, _taken);
        Interlocked.Decrement(ref _pending); // after reading them: the owner may change them from now on
        RunAsHelper(budget, taken);
    }

    private void RunAsHelper(WorkBudget budget, bool taken)
    {
        if (taken)
        {
            try
            {
                if (TryClaimQueued()) Run();
            }
            finally
            {
                budget.Exit();
            }
            return;
        }
        if (State != 0 || !budget.TryEnter()) return;
        try
        {
            if (TryClaimQueued()) Run();
        }
        finally
        {
            budget.Exit();
        }
    }
}
