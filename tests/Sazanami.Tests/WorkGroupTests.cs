using Kaminari.Sazanami.Concurrency;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="WorkGroup"/>: whatever a thread joins, it can do itself — with no helper able to start (its budget full),
/// the joiner runs every item on its own thread; helpers never run more items at once than their budget; a joiner
/// whose item a helper is running runs the group's other items meanwhile; a thread holding a slot of the budget runs
/// items in it (counted once); failures reach the joiner; dropped items never run.
/// </summary>
public class WorkGroupTests
{
    // Long enough for a helper of a busy pool to start (the tests that need one); the others never wait for it.
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Runs a check on a thread of its own and awaits it: a test waiting for helpers to start must not hold a worker of
    /// the pool meanwhile (tests side by side doing so starve the pool those helpers need).
    /// </summary>
    private static Task OnOwnThread(Action check)
    {
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        new Thread(() =>
        {
            try
            {
                check();
                done.SetResult();
            }
            catch (Exception e)
            {
                done.SetException(e);
            }
        }) { IsBackground = true, Name = "work group test" }.Start();
        return done.Task;
    }

    /// <summary>A budget of one thread, taken: no helper can start.</summary>
    private static WorkBudget Full()
    {
        var budget = new WorkBudget(1);
        Assert.True(budget.TryEnter());
        return budget;
    }

    [Fact]
    public void With_no_helper_able_to_start_the_joiner_runs_every_item_itself()
    {
        var group = new WorkGroup(Full());
        int caller = Environment.CurrentManagedThreadId;
        Work<int>[] items = [.. Enumerable.Range(0, 8).Select(i => group.Fork(() => Environment.CurrentManagedThreadId == caller ? i : -1))];
        Assert.Equal([0, 1, 2, 3, 4, 5, 6, 7], items.Select(item => group.Join(item)));
    }

    [Fact]
    public void Items_their_joiners_ran_do_not_stay_queued()
    {
        // No helper can start: each item is claimed by its joiner, which leaves it queued; later forks let those at
        // the head go, whether the joiner takes each at once or the oldest of a few.
        var group = new WorkGroup(Full());
        for (int i = 0; i < 1000; i++)
        {
            int k = i;
            Assert.Equal(k, group.Join(group.Fork(() => k)));
        }
        Assert.True(group.Queued <= 1, $"{group.Queued} items stay queued");
        Queue<Work<int>> ahead = [];
        for (int i = 0; i < 1000; i++)
        {
            int k = i;
            ahead.Enqueue(group.Fork(() => k));
            if (ahead.Count > 3) group.Join(ahead.Dequeue());
        }
        Assert.True(group.Queued <= 5, $"{group.Queued} items stay queued");
        Assert.Equal(2000, group.Forked);
    }

    [Fact]
    public void An_ordered_group_takes_its_items_lowest_order_first()
    {
        // No helper can start: the thread draining the last item runs every one, in an ordered group the lowest order
        // first and those of one order as forked (an item forked without one: order 0); unordered, as forked.
        foreach (bool ordered in (bool[])[true, false])
        {
            var group = new WorkGroup(Full(), ordered);
            List<string> ran = [];
            foreach (var (name, order) in ((string, long)[])[("c", 3), ("a1", 1), ("b", 2), ("a2", 1), ("z", -1), ("a3", 1)])
                group.Fork(() => ran.Add(name), order);
            group.Fork(() => ran.Add("o"));
            group.Drain(group.Fork(() => ran.Add("d"), 4));
            Assert.Equal(ordered ? ["z", "o", "a1", "a2", "a3", "b", "c", "d"] : ["c", "a1", "b", "a2", "z", "a3", "o", "d"], ran);
            Assert.Equal(0, group.Queued);
        }
    }

    [Fact]
    public void A_reads_decodes_are_taken_by_unit() => Assert.True(new DecodeThreads(4).Decodes.Ordered);

    [Theory]
    [InlineData(1)]
    [InlineData(-1)]
    [InlineData(0)]
    public void Items_their_joiners_ran_do_not_stay_queued_in_an_ordered_group(int step)
    {
        // No helper can start. Each item is claimed by its joiner, which leaves it queued: those at the head go as items
        // are forked; those behind a waiting head (orders falling: the newest item first) go once they outnumber it.
        var group = new WorkGroup(Full(), ordered: true);
        int ran = 0;
        for (int i = 0; i < 1000; i++) group.Join(group.Fork(() => ran++, i * step));
        Assert.True(group.Queued <= 1, $"{group.Queued} items stay queued");
        Queue<Work> ahead = [];
        for (int i = 0; i < 1000; i++)
        {
            ahead.Enqueue(group.Fork(() => ran++, i * step));
            if (ahead.Count > 3) group.Join(ahead.Dequeue());
        }
        while (ahead.TryDequeue(out Work? last)) group.Join(last);
        Assert.Equal(2000, ran);
        Assert.True(group.Queued <= 2 * 8 + 1, $"{group.Queued} items stay queued");
    }

    /// <summary>An item of the caller's own, reused: counts its runs.</summary>
    private sealed class Counted : Work
    {
        public int Runs;
        public Func<bool>? Gate;

        protected override void Execute()
        {
            Interlocked.Increment(ref Runs);
            if (Gate is { } gate) Assert.True(gate());
        }
    }

    [Fact]
    public void A_reused_item_runs_once_a_fork_whatever_entries_of_earlier_runs_wait()
    {
        // No helper can start. The item is forked behind another one, then run by its joiner: its entry stays queued
        // behind the waiting one (nothing prunes past it). Reset, the item is idle: taking the queue's oldest items
        // passes its old entry by. Forked again, the old entry claims it, now ready: it runs once, and its new entry
        // finds it done.
        var group = new WorkGroup(Full());
        var item = new Counted();
        group.Fork(item);
        group.Join(item);
        Assert.Equal(1, item.Runs);
        Assert.Throws<InvalidOperationException>(() => group.Fork(item)); // done, not reset
        item.Reset();

        Work before = group.Fork(() => { });
        group.Fork(item);
        group.Join(item); // run by its joiner: its entry stays behind `before`
        item.Reset();
        Assert.False(item.IsDone);
        group.Drain(group.Fork(() => { })); // runs `before` and this one, passing the idle item's entry by
        Assert.True(before.IsDone);
        Assert.Equal(2, item.Runs);
        Assert.False(item.IsDone);

        Work ahead = group.Fork(() => { });
        group.Fork(item); // behind `ahead`: its old entry is gone with `before`'s; a new one, then
        group.Join(item);
        Assert.Equal(3, item.Runs);
        item.Reset();
        group.Fork(item); // now its old entry (behind `ahead`) comes first
        group.Drain(item); // `ahead`, then the old entry, which claims the item
        Assert.Equal(4, item.Runs);
        group.Drain(group.Fork(() => { })); // its new entry finds it done
        Assert.Equal(4, item.Runs);
        Assert.True(ahead.IsDone);
        Assert.True(group.Queued <= 1, $"{group.Queued} entries stay queued");
    }

    [Fact]
    public void A_forked_item_is_neither_forked_again_nor_reset_before_it_is_done()
    {
        var group = new WorkGroup(Full());
        var item = new Counted();
        group.Fork(item);
        Assert.Throws<InvalidOperationException>(() => group.Fork(item));
        Assert.Throws<InvalidOperationException>(item.Reset);
        group.Join(item);
        Assert.Equal(1, item.Runs);
        Assert.False(group.HasWaiting);
    }

    [Fact]
    public void A_reset_item_its_owner_needs_runs_on_the_owner_unforked()
    {
        var item = new Counted();
        item.RunOrWait(); // new: never forked
        item.Reset();
        int caller = Environment.CurrentManagedThreadId, ranOn = -1;
        item.Gate = () => (ranOn = Environment.CurrentManagedThreadId) >= 0;
        item.RunOrWait(); // idle: its owner claims it
        Assert.Equal(2, item.Runs);
        Assert.Equal(caller, ranOn);
    }

    [Fact]
    public Task A_reset_item_is_waited_for_again_blocking_and_asynchronously() => OnOwnThread(() =>
    {
        // Twice an item another thread runs, held at a gate: waited for blocking, then (reset) awaited. A signal kept
        // from the first run would let the second wait return while the item still runs.
        var group = new WorkGroup(Full());
        var item = new Counted();
        foreach (bool async in (bool[])[false, true])
        {
            using var started = new ManualResetEventSlim();
            using var gate = new ManualResetEventSlim();
            item.Gate = () =>
            {
                started.Set();
                return gate.Wait(Patience);
            };
            group.Fork(item);
            var running = new Thread(() => group.Join(item));
            running.Start();
            Assert.True(started.Wait(Patience));
            var opener = new Thread(() =>
            {
                Thread.Sleep(100);
                gate.Set();
            });
            opener.Start();
            if (async) group.JoinAsync(item).AsTask().GetAwaiter().GetResult();
            else group.Wait(item, help: false);
            Assert.True(gate.IsSet); // returned only once the item was done
            Assert.True(item.IsDone);
            running.Join();
            opener.Join();
            item.Reset();
        }
        Assert.Equal(2, item.Runs);
    });

    /// <summary>A reused item that records the last run whose body ended.</summary>
    private sealed class Stamped : Work
    {
        public int Number, Ended;

        protected override void Execute()
        {
            Thread.SpinWait(20);
            Volatile.Write(ref Ended, Number);
        }
    }

    [Fact]
    public Task A_reused_item_another_thread_runs_is_waited_for_until_that_run_ends() => OnOwnThread(() =>
    {
        // Run after run, another thread claims and runs the item while its owner waits for it, then resets and forks it
        // again at once: a wait never returns before the run it waits for has ended (a signal of the run before, set
        // late, would let it).
        var group = new WorkGroup(Full());
        var item = new Stamped();
        const int Runs = 20_000;
        int forked = 0;
        var runner = new Thread(() =>
        {
            for (int run = 1; run <= Runs; run++)
            {
                while (Volatile.Read(ref forked) < run) Thread.SpinWait(1);
                group.TryRun(item);
            }
        }) { IsBackground = true };
        runner.Start();
        for (int run = 1; run <= Runs; run++)
        {
            item.Number = run;
            group.Fork(item);
            Volatile.Write(ref forked, run);
            while (item.IsWaiting) Thread.SpinWait(1); // the runner claims it
            if (run % 3 == 0) while (!item.IsDone) Thread.SpinWait(1); // seen done, as a joiner helping meanwhile sees it
            if (run % 2 == 0) group.Wait(item, help: false);
            else group.JoinAsync(item).AsTask().GetAwaiter().GetResult();
            Assert.Equal(run, Volatile.Read(ref item.Ended));
            item.Reset();
        }
        Assert.True(runner.Join(Patience));
    });

    [Fact]
    public void A_failure_reaches_the_joiner_as_thrown()
    {
        var group = new WorkGroup(Full());
        Work<int> failing = group.Fork<int>(() => throw new InvalidDataException("bad item"));
        Work done = group.Fork(() => { });

        Assert.Equal("bad item", Assert.Throws<InvalidDataException>(() => group.Join(failing)).Message);
        group.Join(done);
        group.Wait(failing); // waiting keeps the failure
        Assert.IsType<InvalidDataException>(failing.Failure);
    }

    [Fact]
    public Task A_joiner_whose_item_a_helper_runs_runs_the_other_items_meanwhile() => OnOwnThread(() =>
    {
        // No helper of the pool takes part (budget full): a thread of the test runs the first item (joining it first, it
        // runs it), as a helper would.
        var group = new WorkGroup(Full());
        using var started = new ManualResetEventSlim();
        using var gate = new ManualResetEventSlim();
        Work<int> first = group.Fork(() =>
        {
            started.Set();
            Assert.True(gate.Wait(Patience));
            return Environment.CurrentManagedThreadId;
        });
        int helper = -1;
        var running = new Thread(() => helper = group.Join(first));
        running.Start();
        Assert.True(started.Wait(Patience));
        int joiner = Environment.CurrentManagedThreadId;
        Work<int>[] others = [.. Enumerable.Range(0, 4).Select(_ => group.Fork(() => Environment.CurrentManagedThreadId))];
        var opener = new Thread(() =>
        {
            // The others are done by the joiner while the first still waits for the gate.
            foreach (Work<int> other in others) SpinWait.SpinUntil(() => other.IsDone, Patience);
            gate.Set();
        });
        opener.Start();
        int ranOn = group.Join(first);
        opener.Join();
        running.Join();
        Assert.Equal(helper, ranOn);
        Assert.NotEqual(joiner, ranOn);
        Assert.All(others, other => Assert.Equal(joiner, group.Join(other)));
    });

    [Fact]
    public void Drain_runs_the_items_before_its_own_first_oldest_first()
    {
        var group = new WorkGroup(Full());
        List<int> order = [];
        Work[] items = [.. Enumerable.Range(0, 4).Select(i => group.Fork(() => order.Add(i)))];
        group.Drain(items[2]);
        Assert.Equal([0, 1, 2], order); // the item after it left for later
        Assert.False(items[3].IsDone);
        group.Drain(items[3]);
        Assert.Equal([0, 1, 2, 3], order);
    }

    [Fact]
    public Task A_joiner_told_not_to_help_waits_and_leaves_the_other_items_alone() => OnOwnThread(() =>
    {
        var group = new WorkGroup(Full());
        using var started = new ManualResetEventSlim();
        using var gate = new ManualResetEventSlim();
        Work<int> first = group.Fork(() =>
        {
            started.Set();
            Assert.True(gate.Wait(Patience));
            return 1;
        });
        var running = new Thread(() => group.Join(first)); // runs it, as a helper would
        running.Start();
        Assert.True(started.Wait(Patience));
        Work<int> other = group.Fork(() => 2);
        var opener = new Thread(() =>
        {
            Thread.Sleep(100);
            gate.Set();
        });
        opener.Start();
        Assert.Equal(1, group.Join(first, help: false));
        Assert.False(other.IsDone); // not run meanwhile
        opener.Join();
        running.Join();
        Assert.Equal(2, group.Join(other));
    });

    [Fact]
    public Task A_joiner_running_an_item_counts_among_the_threads_at_work() => OnOwnThread(() =>
    {
        // A budget of one thread: while this thread runs an item it joined, no helper may start another.
        var budget = new WorkBudget(1);
        Assert.True(budget.TryEnter()); // held until the item runs, so that this thread is the one to run it
        var group = new WorkGroup(budget);
        Work<int>? second = null;
        bool secondRanMeanwhile = true;
        Work first = group.Fork(() =>
        {
            budget.Exit();
            second = group.Fork(() => 2);
            Thread.Sleep(200); // a helper asked for the second has time to start, were a slot free
            secondRanMeanwhile = second.IsDone;
        });
        group.Join(first);
        Assert.False(secondRanMeanwhile);
        Assert.Equal(2, group.Join(second!));
    });

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public Task Helpers_never_run_more_items_at_once_than_their_budget(int threads) => OnOwnThread(() =>
    {
        var group = new WorkGroup(new WorkBudget(threads));
        int running = 0, peak = 0;
        var pool = new Lock();
        Work[] items = [.. Enumerable.Range(0, 24).Select(_ => group.Fork(() =>
        {
            if (!Thread.CurrentThread.IsThreadPoolThread) return; // a joiner is not counted
            int now = Interlocked.Increment(ref running);
            lock (pool) peak = Math.Max(peak, now);
            Thread.Sleep(5);
            Interlocked.Decrement(ref running);
        }))];
        // Joined once helpers are at work (on a busy pool they may start late; the joiner would run every item alone).
        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref running) > 0, Patience), "no helper started");
        var joiner = new Thread(() =>
        {
            foreach (Work item in items) group.Join(item);
        });
        joiner.Start();
        Assert.True(joiner.Join(Patience));
        Assert.InRange(peak, 1, threads);
    });

    [Fact]
    public void A_thread_holds_one_slot_however_often_it_asks()
    {
        var budget = new WorkBudget(2);
        using (WorkBudget.Holding outer = budget.Hold())
        {
            Assert.True(budget.HeldHere);
            using (WorkBudget.Holding inner = budget.Hold())
            {
                Assert.True(budget.TryHold(out WorkBudget.Holding again));
                again.Dispose();
                Assert.Equal(1, budget.Peak);
            }
            Assert.True(budget.HeldHere); // the inner holding took nothing: the outer one still holds
            Assert.True(budget.TryEnter()); // the second slot
            Assert.False(budget.TryEnter());
            budget.Exit();
        }
        Assert.False(budget.HeldHere);
        Assert.True(budget.TryEnter() && budget.TryEnter()); // both slots free again
        Assert.False(budget.TryHold(out _));
    }

    [Fact]
    public Task A_thread_holding_a_slot_runs_items_in_it_and_helpers_take_only_the_slots_left() => OnOwnThread(() =>
    {
        // A budget of two threads, one held here (as a unit of a read holds its slot while its columns decode): the
        // items run in it here, uncounted again, and on at most one helper; never three at once.
        var budget = new WorkBudget(2);
        var group = new WorkGroup(budget);
        int running = 0, peak = 0, onHelpers = 0;
        var gate = new Lock();
        using WorkBudget.Holding holding = budget.Hold();
        Work[] items = [.. Enumerable.Range(0, 24).Select(_ => group.Fork(() =>
        {
            int now = Interlocked.Increment(ref running);
            lock (gate) peak = Math.Max(peak, now);
            if (Thread.CurrentThread.IsThreadPoolThread) Interlocked.Increment(ref onHelpers);
            Thread.Sleep(5);
            Interlocked.Decrement(ref running);
        }))];
        // Drained once a helper is at work (on a busy pool it may start late; this thread would run every item alone).
        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref onHelpers) > 0, Patience), "no helper started");
        foreach (Work item in items) group.Drain(item);
        Assert.InRange(peak, 1, 2);
        Assert.Equal(2, budget.Peak); // this thread and one helper, each counted once
    });

    [Fact]
    public Task Waiting_within_the_budget_runs_the_item_only_on_a_thread_free() => OnOwnThread(() =>
    {
        // Every thread of the budget at work (held here): the waiter does not run the item; once one frees up, the item
        // is run (by the waiter, or by the helper asked for when it was queued, if that one starts only now).
        var budget = new WorkBudget(1);
        Assert.True(budget.TryEnter());
        var group = new WorkGroup(budget);
        Work item = group.Fork(() => { });
        var waiter = new Thread(() => group.WaitWithin(item));
        waiter.Start();
        Thread.Sleep(200);
        Assert.False(item.IsDone);
        budget.Exit();
        Assert.True(waiter.Join(Patience));
        Assert.True(item is { IsDone: true, Ran: true });
    });

    [Fact]
    public void A_dropped_item_no_one_started_never_runs()
    {
        var group = new WorkGroup(Full());
        int ran = 0;
        Work item = group.Fork(() => Interlocked.Increment(ref ran));
        WorkGroup.Drop(item);
        Assert.True(item.IsDone);
        Assert.False(item.Ran);
        Work<int> other = group.Fork(() => 7);
        Assert.Equal(7, group.Join(other)); // the dropped one is skipped, not run, by the next joiner
        Assert.Equal(0, ran);
    }

    [Fact]
    public void Items_wait_until_a_thread_claims_them_whoever_it_is()
    {
        var group = new WorkGroup(Full());
        Assert.False(group.HasWaiting);
        Work<int> first = group.Fork(() => 1);
        Work<int> second = group.Fork(() => 2);
        Work dropped = group.Fork(() => { });
        Assert.True(group.HasWaiting);
        Assert.Equal(2, group.Join(second)); // claimed by its joiner
        WorkGroup.Drop(dropped); // let go: never to be claimed
        Assert.True(group.HasWaiting); // the first still
        Assert.Equal(1, group.Join(first));
        Assert.False(group.HasWaiting);
        Assert.Equal(1, group.Join(first)); // joined again: nothing claimed twice
        Assert.False(group.HasWaiting);
    }

    [Fact]
    public Task An_item_a_helper_starts_waits_no_longer() => OnOwnThread(() =>
    {
        var group = new WorkGroup(new WorkBudget(2));
        using var started = new ManualResetEventSlim();
        using var gate = new ManualResetEventSlim();
        Work item = group.Fork(() =>
        {
            started.Set();
            Assert.True(gate.Wait(Patience));
        });
        Assert.True(started.Wait(Patience));
        Assert.False(group.HasWaiting);
        gate.Set();
        group.Join(item);
    });

    [Fact]
    public Task A_dropped_item_a_helper_runs_is_waited_for() => OnOwnThread(() =>
    {
        var group = new WorkGroup(Full());
        using var started = new ManualResetEventSlim();
        int done = 0;
        Work item = group.Fork(() =>
        {
            started.Set();
            Thread.Sleep(50);
            Volatile.Write(ref done, 1);
        });
        var running = new Thread(() => group.Join(item)); // runs it, as a helper would
        running.Start();
        Assert.True(started.Wait(Patience));
        WorkGroup.Drop(item);
        running.Join();
        Assert.True(item.Ran);
        Assert.Equal(1, Volatile.Read(ref done));
    });

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(64)]
    public void For_runs_every_index_once_with_a_state_per_thread_at_work(int threads)
    {
        int[] runs = new int[1000];
        long total = 0;
        int states = 0, finished = 0;
        WorkGroup.For(0, runs.Length, threads, () => { Interlocked.Increment(ref states); return new long[1]; },
            (i, sum) => { Interlocked.Increment(ref runs[i]); sum[0] += i; Thread.SpinWait(50); },
            sum => { Interlocked.Add(ref total, sum[0]); Interlocked.Increment(ref finished); });
        Assert.All(runs, r => Assert.Equal(1, r));
        Assert.Equal(999L * 1000 / 2, total);
        Assert.Equal(states, finished);
        Assert.InRange(states, 1, threads);
    }

    [Fact]
    public void For_rethrows_the_lowest_failing_index_as_thrown_and_starts_no_index_after_it()
    {
        int ran = 0;
        var e = Assert.Throws<InvalidDataException>(() => WorkGroup.For(0, 10_000, 1, i =>
        {
            Interlocked.Increment(ref ran);
            if (i is 3 or 7) throw new InvalidDataException($"index {i}");
        }));
        Assert.Equal("index 3", e.Message);
        Assert.Equal(4, ran); // one thread: nothing after the failure
        Assert.Throws<ArgumentOutOfRangeException>(() => WorkGroup.For(0, 1, 0, _ => { }));
        WorkGroup.For(5, 5, 4, _ => throw new InvalidOperationException()); // nothing to run
    }

    [Fact]
    public Task For_runs_on_helpers_beside_the_caller() => OnOwnThread(() =>
    {
        // Every index waits for a second one to be running: only threads at work side by side get through.
        using var barrier = new Barrier(2);
        bool[] met = new bool[2];
        WorkGroup.For(0, 2, 2, i => met[i] = barrier.SignalAndWait(Patience));
        Assert.Equal([true, true], met);
    });

    [Fact]
    public Task ForAsync_without_async_runs_blocking_bodies_on_helpers_beside_the_caller() => OnOwnThread(() =>
    {
        using var barrier = new Barrier(2);
        bool[] met = new bool[2];
        ValueTask loop = WorkGroup.ForAsync(2, 2, (i, _) =>
        {
            met[i] = barrier.SignalAndWait(Patience);
            return ValueTask.CompletedTask;
        }, async: false, CancellationToken.None);
        Assert.True(loop.IsCompletedSuccessfully); // blocking: done when it returns
        Assert.Equal([true, true], met);
    });

    [Fact]
    public Task For_rethrows_the_lowest_failing_index_whichever_failed_first() => OnOwnThread(() =>
    {
        // Both run side by side; index 0 fails first, index 1 after it: index 0's failure is the one thrown, not the
        // latest.
        using var zeroFailed = new ManualResetEventSlim();
        using var bothStarted = new Barrier(2);
        var e = Assert.Throws<InvalidDataException>(() => WorkGroup.For(0, 2, 2, i =>
        {
            Assert.True(bothStarted.SignalAndWait(Patience));
            if (i == 0)
            {
                zeroFailed.Set();
                throw new InvalidDataException("index 0");
            }
            Assert.True(zeroFailed.Wait(Patience));
            Thread.Sleep(20);
            throw new InvalidDataException("index 1");
        }));
        Assert.Equal("index 0", e.Message);
    });

    [Fact]
    public async Task ForAsync_awaits_at_most_its_degree_at_once_and_runs_blocking_on_the_caller_without_async()
    {
        int running = 0, peak = 0;
        int[] runs = new int[40];
        await WorkGroup.ForAsync(runs.Length, 3, async (i, token) =>
        {
            int now = Interlocked.Increment(ref running);
            InterlockedMax(ref peak, now);
            await Task.Delay(2, token);
            Interlocked.Decrement(ref running);
            Interlocked.Increment(ref runs[i]);
        }, async: true, CancellationToken.None);
        Assert.All(runs, r => Assert.Equal(1, r));
        Assert.InRange(peak, 1, 3);

        int[] blocking = new int[40];
        await WorkGroup.ForAsync(blocking.Length, 1, (i, _) => { blocking[i] = Environment.CurrentManagedThreadId; return ValueTask.CompletedTask; },
            async: false, CancellationToken.None);
        Assert.All(blocking, id => Assert.Equal(Environment.CurrentManagedThreadId, id));

        static void InterlockedMax(ref int target, int value)
        {
            for (int seen; value > (seen = Volatile.Read(ref target)) && Interlocked.CompareExchange(ref target, value, seen) != seen;) { }
        }
    }

    [Fact]
    public async Task ForAsync_cancels_the_running_bodies_after_a_failure_and_rethrows_the_failure_not_their_cancellation()
    {
        int cancelled = 0;
        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await WorkGroup.ForAsync(8, 8, async (i, token) =>
        {
            if (i == 5) throw new InvalidDataException("index 5");
            try
            {
                await Task.Delay(Patience, token);
            }
            catch (OperationCanceledException)
            {
                Interlocked.Increment(ref cancelled);
                throw;
            }
        }, async: true, CancellationToken.None));
        Assert.Equal("index 5", e.Message);
        Assert.Equal(5, cancelled); // 0–4 were waiting; 6 and 7 never started
    }

    [Fact]
    public async Task An_asynchronous_joiner_runs_an_item_no_one_started_and_awaits_one_running()
    {
        var group = new WorkGroup(Full());
        Work<string> waiting = group.Fork(() => "ran here");
        Assert.Equal("ran here", await group.JoinAsync(waiting));

        var helped = new WorkGroup(Full());
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var gate = new ManualResetEventSlim();
        Work<int> running = helped.Fork(() =>
        {
            started.SetResult();
            Assert.True(gate.Wait(Patience));
            return 42;
        });
        var runner = new Thread(() => helped.Join(running)); // runs it, as a helper would
        runner.Start();
        await started.Task.WaitAsync(Patience);
        ValueTask<int> joined = helped.JoinAsync(running);
        Assert.False(joined.IsCompleted);
        gate.Set();
        Assert.Equal(42, await joined);
        runner.Join();
        await Assert.ThrowsAsync<InvalidDataException>(async () => await group.JoinAsync(group.Fork(() => throw new InvalidDataException())));
    }
}
