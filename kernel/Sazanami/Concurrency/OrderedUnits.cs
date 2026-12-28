namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// A group of units for <see cref="OrderedUnits{TGroup, TResult}"/> (a file of a dataset, say): its units known so far
/// and whether more may come (a group whose units are found as it is read: a stream scanned), what each unit weighs,
/// and what it holds (freed once its units are all taken and nothing keeps it).
/// </summary>
/// <param name="index">The group's place among the groups (its order).</param>
internal abstract class UnitGroup(int index) : IDisposable
{
    private readonly object _lock = new();
    private int _joined, _taken, _holds;
    private bool _complete, _freed;

    /// <summary>The group's place among the groups.</summary>
    public int Index => index;

    /// <summary>The units found so far and whether the group is over (no unit left to find), read at once.</summary>
    public abstract (int Found, bool Over) Progress { get; }

    /// <summary>What ended the group's finding of units, if it failed (once over): delivered after its units found, in order.</summary>
    public virtual Exception? Failure => null;

    /// <summary>
    /// Finds units until <paramref name="units"/> are found or the group is over. Asynchronously (<paramref name="async"/>)
    /// it returns at once, the work on the pool (called under the window's lock, so that a request gate can be entered
    /// in order); blocking, it does the work on the calling thread (a work item of the window's, outside its lock) and
    /// is complete when it returns. A group whose units are all known never is asked.
    /// </summary>
    public virtual ValueTask FindAsync(int units, bool async, CancellationToken cancellationToken) => ValueTask.CompletedTask;

    /// <summary>The size of unit <paramref name="unit"/> counted against the window's budget.</summary>
    public abstract long UnitBytes(int unit);

    /// <summary>The rows of unit <paramref name="unit"/> when known (counted against the rows to plan), else -1.</summary>
    public virtual long UnitRows(int unit) => -1;

    /// <summary>Frees what the group holds (once).</summary>
    protected abstract void Free();

    // ---- the window's bookkeeping --------------------------------------------------------------------------------------

    /// <summary>The group's units found that joined the window (placeholders aside).</summary>
    internal int Joined { get; set; }

    /// <summary>The finding of units running, or the last one (a failed one stays).</summary>
    internal UnitFinding? Finding { get; set; }

    /// <summary>Whether every unit of the group joined, the last placeholder or failure included.</summary>
    internal bool Complete
    {
        get
        {
            lock (_lock) return _complete;
        }
        set
        {
            lock (_lock) _complete = value;
        }
    }

    /// <summary>Whether every unit joined was taken.</summary>
    internal bool AllTaken
    {
        get
        {
            lock (_lock) return _taken == _joined;
        }
    }

    /// <summary>One more unit joined.</summary>
    internal void UnitJoined()
    {
        lock (_lock) _joined++;
    }

    /// <summary>One more unit taken; true when it was the last (the group is then freed, once nothing keeps it).</summary>
    internal bool Taken()
    {
        bool free;
        lock (_lock)
        {
            _taken++;
            if (!(_complete && _taken >= _joined)) return false;
            free = _holds == 0;
        }
        if (free) Dispose();
        return true;
    }

    /// <summary>Keeps the group for a result beyond its last unit taken (the consumer then calls <see cref="Release"/>).</summary>
    internal void Hold()
    {
        lock (_lock) _holds++;
    }

    /// <summary>A result's hold let go: the group freed if every unit was taken and nothing else keeps it.</summary>
    public void Release()
    {
        lock (_lock)
        {
            if (--_holds != 0 || !(_complete && _taken >= _joined)) return;
        }
        Dispose();
    }

    /// <summary>Frees the group (once), whatever is left of it.</summary>
    public void Dispose()
    {
        lock (_lock)
        {
            if (_freed) return;
            _freed = true;
        }
        Free();
    }
}

/// <summary>
/// A group's finding of units, for <see cref="OrderedUnits{TGroup, TResult}"/>: its task (asynchronously), or its work
/// item (blocking) and how it ended, recorded under the window's lock by the item itself (its item is done only once
/// it returns, and it fills the window on before).
/// </summary>
internal sealed class UnitFinding
{
    public Task? Task { get; init; }

    public Work? Work { get; init; }

    /// <summary>Blocking: whether it ended (under the window's lock).</summary>
    public bool Ended { get; set; }

    /// <summary>Blocking: what it failed with, once ended (null: it did not).</summary>
    public Exception? Failure { get; set; }

    /// <summary>Whether it runs still.</summary>
    public bool Running => Task is { } task ? !task.IsCompleted : !Ended;

    /// <summary>What it failed with, once ended (null: it did not, or runs still).</summary>
    public Exception? Failed => Task is { IsCompleted: true, IsCompletedSuccessfully: false } task
        ? task.Exception?.InnerException ?? new OperationCanceledException()
        : Failure;
}

/// <summary>What <see cref="OrderedUnits{TGroup, TResult}"/> runs: the groups in order, planned, and their units, started.</summary>
/// <remarks>
/// Dual-mode, as the window is. Asynchronously (<c>async</c> true) <see cref="Plan"/> and <see cref="Start"/> return at
/// once, their work on the pool, and are called under the window's lock (a request gate entered there is entered in
/// order). Blocking (<c>async</c> false) they are called by a work item of the window's, outside its lock, and do the
/// work on the calling thread: complete when they return, never waiting for a worker of the pool (a request gate is
/// entered there, blocking: never while an item waits to start).
/// </remarks>
internal interface IUnitSource<TGroup, TResult> where TGroup : UnitGroup where TResult : class, IDisposable
{
    /// <summary>The next group to plan, in order (null when none is left).</summary>
    int? NextGroup();

    /// <summary>Whether a group is left to plan (no <see cref="NextGroup"/> asked).</summary>
    bool GroupsLeft { get; }

    /// <summary>Plans group <paramref name="group"/> (asked in the groups' order).</summary>
    ValueTask<TGroup> Plan(int group, bool async, CancellationToken cancellationToken);

    /// <summary>
    /// Starts unit <paramref name="unit"/> of <paramref name="group"/>. <paramref name="last"/> says that no group is left
    /// and fewer units than the window's few are left to start.
    /// </summary>
    ValueTask<TResult> Start(TGroup group, int unit, bool last, bool async, CancellationToken cancellationToken);

    /// <summary>The result of a group that has no unit (or whose units were all taken before it was over).</summary>
    TResult Empty(TGroup group);

    /// <summary>Whether the consumer may still need the group of <paramref name="result"/> (it then calls <see cref="UnitGroup.Release"/>).</summary>
    bool Keeps(TResult result);
}

/// <summary>What <see cref="OrderedUnits{TGroup, TResult}"/> allows.</summary>
/// <param name="Ahead">The most units started and not taken (the one taken next always starts).</param>
/// <param name="Bytes">The most unit bytes started and not taken, beyond the one taken next.</param>
/// <param name="Groups">The most groups planning, planned or joined with units not taken.</param>
/// <param name="RowsToPlan">Once the units joined hold this many rows (those that know theirs), no group is planned (null: no bound).</param>
/// <param name="FewUnits">Units started while no group is left and fewer than this many are left to start are told so (0: never).</param>
/// <param name="Grows">
/// Whether the consumer may stop after a few units, no one knows how many: the window begins with the one taken next alone, and each unit
/// taken doubles it, up to <paramref name="Ahead"/> (the groups planned ahead likewise).
/// </param>
internal readonly record struct OrderedUnitsLimits(int Ahead, long Bytes, int Groups, long? RowsToPlan = null, int FewUnits = 0, bool Grows = false);

/// <summary>
/// Runs the units of groups (the record batches or row groups of a dataset's files, say) ahead of a consumer that takes
/// their results in order: the unit taken next always starts; the others start up to <see cref="OrderedUnitsLimits.Ahead"/>
/// beyond it while their bytes stay within <see cref="OrderedUnitsLimits.Bytes"/>. Groups are planned ahead (up to
/// <see cref="OrderedUnitsLimits.Groups"/> at once, while the units known ahead run short), and join in order as their
/// plans complete. A group whose units are found as it is read finds them in the background, a window's worth at a
/// time, once planned; its units join as they are found, the groups after it once it is over. A group is freed when
/// its last unit is taken.
/// </summary>
/// <remarks>
/// <para>
/// Two modes, chosen when the window is made. Asynchronously, plans, findings and units are tasks on the pool, awaited
/// by <see cref="NextAsync"/>. Blocking, they are items of a <see cref="WorkGroup"/>: run by helpers of the pool, or by
/// the consumer when it needs one no helper has started (<see cref="Next"/>; it never helps with later ones, which would
/// hold it past its own), so a consumer on a pool with no worker to spare still reads. An item that ends fills the
/// window on itself, under its lock. Blocking suits work that completes on the thread that runs it (local reads): an
/// item that waits for an asynchronous request holds a worker of the pool while the request's continuation waits for
/// one — over such a source a blocking consumer takes the asynchronous mode and waits for its results.
/// </para>
/// <para>
/// Failures come in order: a plan's when the consumer reaches its group, a unit's when it is taken, a group's failure
/// to find its units after the units it found. Disposing the window stops the work, waits for what runs (blocking:
/// items no one started never run), frees the results not taken, then the groups. One consumer takes the results.
/// </para>
/// </remarks>
internal sealed class OrderedUnits<TGroup, TResult> : IDisposable, IAsyncDisposable where TGroup : UnitGroup where TResult : class, IDisposable
{
    private readonly IUnitSource<TGroup, TResult> _source;
    private readonly OrderedUnitsLimits _limits;
    private readonly bool _async;
    private readonly WorkGroup? _work; // blocking
    private readonly CancellationTokenSource _cancel;
    private readonly object _lock = new();
    private readonly List<Unit?> _units = [];
    private readonly List<Planning?> _plans = [];     // the groups planning or planned, in order (null once joined)
    private readonly HashSet<TGroup> _live = [];       // the groups joined whose units are not all taken
    private TGroup? _tail;                             // a group joined that is still finding units (those after it wait)
    private int _integrated, _head, _started;
    private long _inFlight, _plannedRows;
    private bool _disposed;

    /// <param name="source">The groups and their units.</param>
    /// <param name="limits">What the window allows.</param>
    /// <param name="async">The mode: <see cref="NextAsync"/> awaiting tasks (true), or <see cref="Next"/> joining work items (false).</param>
    /// <param name="cancellationToken">Cancels the work not taken.</param>
    /// <param name="helpers">Blocking: the helpers of the pool at work at once (null: no bound; tests pass none to have the consumer do everything).</param>
    public OrderedUnits(IUnitSource<TGroup, TResult> source, OrderedUnitsLimits limits, bool async, CancellationToken cancellationToken = default,
        WorkBudget? helpers = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.Ahead);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.Groups);
        _source = source;
        _limits = limits;
        _async = async;
        if (!async) _work = new WorkGroup(helpers, units: true);
        _cancel = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
    }

    /// <summary>The most unit bytes and units started and not taken at once, and groups at once (for tests).</summary>
    public (long Bytes, int Units, int Groups) Peak { get; private set; }

    private sealed class Unit(TGroup group, int index, long bytes)
    {
        public TGroup Group => group;

        public int Index => index;

        public long Bytes => bytes;

        /// <summary>Asynchronously its task; in either mode a placeholder's (an empty result, a failure), complete.</summary>
        public Task<TResult>? Task { get; set; }

        /// <summary>Blocking: its work item.</summary>
        public Work<TResult>? Work { get; set; }

        public bool Started => Task is not null || Work is not null;
    }

    /// <summary>A group planning: its task, or its work item and (under the lock, once planned) the group.</summary>
    private sealed class Planning
    {
        public Task<TGroup>? Task { get; set; }

        public Work<TGroup>? Work { get; set; }

        /// <summary>Blocking: the group, once planned (its item is done only once it returns).</summary>
        public TGroup? Group { get; set; }

        /// <summary>The group once planned, else null.</summary>
        public TGroup? Planned => Task is { IsCompletedSuccessfully: true } task ? task.Result : Group;
    }

    /// <summary>Blocking: the next unit's result, in order; null when every unit was taken.</summary>
    /// <exception cref="ObjectDisposedException">The window was disposed.</exception>
    public TResult? Next()
    {
        if (_async) throw new InvalidOperationException("An asynchronous window is taken with NextAsync.");
        return NextAsync().GetAwaiter().GetResult(); // blocking, every await inside meets a task done already
    }

    /// <summary>
    /// The next unit's result, in order; null when every unit was taken. Blocking (a window made so), it is complete when
    /// it returns: the work it needs was run here or waited for.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The window was disposed.</exception>
    public async Task<TResult?> NextAsync()
    {
        while (true)
        {
            UnitFinding? finding = null;
            Planning? plan = null;
            lock (_lock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                Fill();
                if (_head < _units.Count) break;
                if (_tail is { Finding: { } found })
                {
                    finding = found; // the tail finds more units (its failure joins as one)
                }
                else
                {
                    if (_integrated == _plans.Count) return null; // every group planned and taken
                    plan = _plans[_integrated]!;
                }
            }
            // A failure to plan surfaces here, in order.
            if (plan is { Work: { } planning }) _work!.Join(planning, help: false);
            else if (plan is not null) await plan.Task!.ConfigureAwait(false);
            else if (finding!.Work is { } work) _work!.Wait(work, help: false);
            else await finding.Task!.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
        Unit unit;
        lock (_lock) unit = _units[_head]!;
        TResult result = unit.Work is { } item ? _work!.Join(item, help: false) : await unit.Task!.ConfigureAwait(false);
        lock (_lock)
        {
            unit.Task = null;
            unit.Work = null;
            _inFlight -= unit.Bytes;
            _units[_head++] = null;
            if (_source.Keeps(result)) unit.Group.Hold();
            if (unit.Group.Taken()) _live.Remove(unit.Group);
        }
        return result;
    }

    /// <summary>Under the lock: the most units started and not taken now (<see cref="OrderedUnitsLimits.Grows"/>).</summary>
    private int Ahead => _limits.Grows && _head < 30 ? Math.Min(_limits.Ahead, 1 << _head) : _limits.Ahead;

    /// <summary>
    /// Under the lock: joins the tail's units found and the plans completed in order, starts the units the window allows,
    /// plans more groups while the units known ahead run short.
    /// </summary>
    private void Fill()
    {
        if (_disposed) return;
        if (_tail is { } tail)
        {
            Extend(tail); // the units found (before a failure too)
            if (_tail == tail && tail.Finding is { Failed: { } failure })
            {
                // The finding failed (the group's own failure is its Failure): in order, as a unit.
                Join(tail, new Unit(tail, -1, 0) { Task = Task.FromException<TResult>(failure) });
                tail.Complete = true;
                _tail = null;
            }
            else if (_tail == tail) Find(tail); // the next stretch, unless one runs
        }
        while (_tail is null && _integrated < _plans.Count && _plans[_integrated]!.Planned is { } group)
        {
            _plans[_integrated++] = null;
            _live.Add(group);
            Extend(group);
        }
        while (_started < _units.Count && (_started == _head || _started - _head < Ahead && _inFlight + _units[_started]!.Bytes <= _limits.Bytes))
        {
            Unit unit = _units[_started++]!;
            if (unit.Started) continue; // a placeholder, or a failure
            _inFlight += unit.Bytes;
            bool last = _limits.FewUnits > 0 && _units.Count - _started < _limits.FewUnits && _tail is null && _integrated == _plans.Count && !_source.GroupsLeft;
            CancellationToken token = _cancel.Token;
            if (_async) unit.Task = _source.Start(unit.Group, unit.Index, last, async: true, token).AsTask();
            else unit.Work = _work!.Fork(() => DualMode.Sync(_source.Start(unit.Group, unit.Index, last, async: false, token)));
            Peak = Peak with { Bytes = Math.Max(Peak.Bytes, _inFlight), Units = Math.Max(Peak.Units, _started - _head) };
        }
        // Groups at once: those planning or planned and not joined, and those joined with units not taken.
        while (_plans.Count - _integrated + _live.Count < (_limits.Grows ? Math.Min(_limits.Groups, Ahead) : _limits.Groups) && _units.Count - _head < Ahead && !(_plannedRows >= _limits.RowsToPlan)
               && _source.NextGroup() is int next)
        {
            _plans.Add(Plan(next));
            Peak = Peak with { Groups = Math.Max(Peak.Groups, _plans.Count - _integrated + _live.Count) };
        }
    }

    /// <summary>
    /// Under the lock: the units of <paramref name="group"/> found join; once it is over, its failure joins as a unit too
    /// (in order), or an empty unit when every unit was taken already (taking it frees the group). A group still finding
    /// units becomes the tail.
    /// </summary>
    private void Extend(TGroup group)
    {
        var (found, over) = group.Progress; // read at once: the group finds units outside the lock
        for (; group.Joined < found; group.Joined++)
        {
            long rows = group.UnitRows(group.Joined);
            if (rows > 0) _plannedRows += rows;
            Join(group, new Unit(group, group.Joined, group.UnitBytes(group.Joined)));
        }
        if (!over)
        {
            _tail = group;
            Find(group); // unless it finds already (the consumer may wait for it next)
            return;
        }
        if (group.Failure is { } failure) Join(group, new Unit(group, -1, 0) { Task = Task.FromException<TResult>(failure) });
        else if (group.AllTaken) Join(group, new Unit(group, -1, 0) { Task = Task.FromResult(_source.Empty(group)) });
        group.Complete = true;
        if (_tail == group) _tail = null;
    }

    private void Join(TGroup group, Unit unit)
    {
        _units.Add(unit);
        group.UnitJoined();
    }

    /// <summary>Under the lock: plans a group; once planned it starts finding its units (if it must), and the window fills on.</summary>
    private Planning Plan(int index)
    {
        var planning = new Planning();
        CancellationToken token = _cancel.Token;
        if (_async)
        {
            planning.Task = _source.Plan(index, async: true, token).AsTask();
            planning.Task.ContinueWith(done =>
            {
                lock (_lock)
                {
                    if (done.IsCompletedSuccessfully) Find(done.Result);
                    Fill();
                }
            }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
            return planning;
        }
        planning.Work = _work!.Fork(() =>
        {
            TGroup group;
            try
            {
                group = DualMode.Sync(_source.Plan(index, async: false, token));
            }
            catch
            {
                lock (_lock) Fill(); // the consumer meets the failure joining this item
                throw;
            }
            lock (_lock)
            {
                planning.Group = group;
                Find(group);
                Fill();
            }
            return group;
        });
        return planning;
    }

    /// <summary>
    /// Under the lock: <paramref name="group"/> finds the units of a window more, unless it is over, a finding runs or
    /// failed, or the window is disposed; once done, the window fills on and the group finds more.
    /// </summary>
    private void Find(TGroup group)
    {
        var (found, over) = group.Progress;
        if (_disposed || over || group.Finding is { Running: true } or { Failed: not null }) return;
        int units = found + Ahead;
        CancellationToken token = _cancel.Token;
        if (_async)
        {
            Task task = group.FindAsync(units, async: true, token).AsTask();
            group.Finding = new UnitFinding { Task = task };
            task.ContinueWith(_ =>
            {
                lock (_lock)
                {
                    Find(group);
                    Fill();
                }
            }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
            return;
        }
        UnitFinding? blocking = null;
        blocking = new UnitFinding
        {
            Work = _work!.Fork(() =>
            {
                Exception? failure = null;
                try
                {
                    DualMode.Sync(group.FindAsync(units, async: false, token));
                }
                catch (Exception e)
                {
                    failure = e;
                }
                lock (_lock)
                {
                    blocking!.Failure = failure;
                    blocking.Ended = true;
                    Find(group);
                    Fill();
                }
            }),
        };
        group.Finding = blocking;
    }

    /// <summary>Stops the work, waits for what runs, frees the results not taken, then the groups.</summary>
    public void Dispose()
    {
        if (_async) DisposeAsync().AsTask().GetAwaiter().GetResult();
        else DualMode.Sync(DisposeAsync());
    }

    /// <inheritdoc cref="Dispose"/>
    public async ValueTask DisposeAsync()
    {
        Planning[] plans;
        Unit[] running;
        TGroup[] live;
        lock (_lock)
        {
            if (_disposed) return;
            _disposed = true;
            _cancel.Cancel();
            plans = [.. _plans.Skip(_integrated).OfType<Planning>()];
            running = [.. _units.Skip(_head).OfType<Unit>().Where(static u => u.Started)];
            live = [.. _live];
        }
        // What runs finishes first (a unit reads its group), then everything is freed; blocking, what no one started never runs.
        foreach (Unit unit in running)
        {
            if (unit.Work is { } work)
            {
                WorkGroup.Drop(work);
                if (work is { Ran: true, Failure: null }) work.Result.Dispose();
                continue;
            }
            try
            {
                (await unit.Task!.ConfigureAwait(false)).Dispose();
            }
            catch
            {
                // abandoned: its error no longer matters
            }
        }
        foreach (Planning plan in plans)
        {
            TGroup group;
            if (plan.Work is { } work)
            {
                WorkGroup.Drop(work);
                if (work is not { Ran: true, Failure: null }) continue;
                group = work.Result;
            }
            else
            {
                try
                {
                    group = await plan.Task!.ConfigureAwait(false);
                }
                catch
                {
                    continue; // abandoned
                }
            }
            await Found(group).ConfigureAwait(false);
            group.Dispose();
        }
        foreach (TGroup group in live)
        {
            await Found(group).ConfigureAwait(false);
            group.Dispose();
        }
        _cancel.Dispose();

        // A finding still running (cancelled; none starts once the window is disposed); blocking, one no one started never runs.
        static async ValueTask Found(TGroup group)
        {
            if (group.Finding is { Work: { } work }) WorkGroup.Drop(work);
            else if (group.Finding is { Task: { } finding }) await finding.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }
}
