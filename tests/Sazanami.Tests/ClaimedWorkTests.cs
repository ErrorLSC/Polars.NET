using Kaminari.Sazanami.Concurrency;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="ClaimedWork.Offer"/>: the helper takes a thread of the budget when it starts, never while it is queued —
/// with none left then, or the work claimed already, it leaves the work to whoever needs it, holding nothing.
/// </summary>
public class ClaimedWorkTests
{
    // Long enough for a helper of a busy pool to start.
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    private sealed class Probe : ClaimedWork
    {
        public int RanOn { get; private set; } = -1;
        public int Runs;

        protected override void Execute()
        {
            RanOn = Environment.CurrentManagedThreadId;
            Interlocked.Increment(ref Runs);
        }

        /// <summary>Ready for another run (reused).</summary>
        public void Again() => Reset();
    }

    /// <summary>Runs a check on a thread of its own: a test waiting for a helper must not hold a worker of the pool.</summary>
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
        }) { IsBackground = true, Name = "claimed work test" }.Start();
        return done.Task;
    }

    /// <summary>The pool's queue drained and its helpers given time to look at what they took.</summary>
    private static void PoolSettled()
    {
        Assert.True(SpinWait.SpinUntil(() => ThreadPool.PendingWorkItemCount == 0, Patience));
        Thread.Sleep(200);
    }

    [Fact]
    public Task A_helper_with_a_thread_left_runs_the_work_and_gives_the_thread_back() => OnOwnThread(() =>
    {
        var budget = new WorkBudget(1);
        var work = new Probe();
        work.Offer(budget);
        Assert.True(SpinWait.SpinUntil(() => work.IsDone, Patience));
        Assert.True(SpinWait.SpinUntil(() => budget.HasFree, Patience));
        Assert.NotEqual(Environment.CurrentManagedThreadId, work.RanOn);
        Assert.Equal(1, budget.Peak);
        work.Complete();
    });

    [Fact]
    public Task A_helper_finding_no_thread_left_leaves_the_work_to_the_caller() => OnOwnThread(() =>
    {
        var budget = new WorkBudget(1);
        Assert.True(budget.TryEnter()); // the one thread, taken
        var work = new Probe();
        work.Offer(budget);
        PoolSettled();
        Assert.False(work.IsDone);
        budget.Exit();
        work.Complete(); // runs here
        Assert.Equal(Environment.CurrentManagedThreadId, work.RanOn);
        Assert.Equal(1, budget.Peak);
    });

    [Fact]
    public Task A_helper_of_work_already_done_takes_no_thread() => OnOwnThread(() =>
    {
        var budget = new WorkBudget(1);
        var work = new Probe();
        work.Complete(); // run here, before any helper
        work.Offer(budget);
        PoolSettled();
        Assert.Equal(0, budget.Peak);
        Assert.Equal(Environment.CurrentManagedThreadId, work.RanOn);
    });

    [Fact]
    public Task Reused_work_helped_within_one_budget_and_offered_within_another_gives_each_its_threads_back() => OnOwnThread(() =>
    {
        // One work, reused run after run, queued for helpers alternately within two budgets, the two ways (helped: a
        // thread taken by the caller; offered: one the helper takes), its earlier helpers often not started yet: each
        // helper gives back to its own budget the thread its way says, and the work runs once a run.
        var helped = new WorkBudget(1);
        var offered = new WorkBudget(1);
        var work = new Probe();
        for (int run = 0; run < 400; run++)
        {
            if (run % 2 == 0)
            {
                if (helped.TryEnter()) work.Help(helped);
            }
            else work.Offer(offered);
            work.Complete();
            work.Again();
        }
        work.Complete();
        PoolSettled();
        Assert.Equal(401, work.Runs);
        foreach (WorkBudget budget in (WorkBudget[])[helped, offered])
        {
            Assert.True(budget.TryEnter()); // every thread given back, and no more than taken
            Assert.False(budget.TryEnter());
            budget.Exit();
        }
    });

    private sealed class Stamped : ClaimedWork
    {
        public int Number, Ended;

        protected override void Execute()
        {
            Thread.SpinWait(20);
            Volatile.Write(ref Ended, Number);
        }

        public void Again() => Reset();
    }

    [Fact]
    public Task Reused_work_another_thread_runs_is_waited_for_until_that_run_ends() => OnOwnThread(() =>
    {
        // Run after run, another thread claims and runs the work while its owner waits for it, then resets it at once:
        // a wait never returns before the run it waits for has ended.
        var work = new Stamped();
        const int Runs = 20_000;
        int ready = 0;
        var runner = new Thread(() =>
        {
            for (int run = 1; run <= Runs; run++)
            {
                while (Volatile.Read(ref ready) < run) Thread.SpinWait(1);
                if (work.TryClaim()) work.Run();
            }
        }) { IsBackground = true };
        runner.Start();
        for (int run = 1; run <= Runs; run++)
        {
            work.Again();
            work.Number = run;
            Volatile.Write(ref ready, run);
            Thread.SpinWait(run % 64); // the runner claims it first, or this thread does (either way, a run)
            work.Wait();
            Assert.Equal(run, Volatile.Read(ref work.Ended));
        }
        Assert.True(runner.Join(Patience));
    });
}
