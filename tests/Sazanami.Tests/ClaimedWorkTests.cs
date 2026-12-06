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

        protected override void Execute() => RanOn = Environment.CurrentManagedThreadId;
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
}
