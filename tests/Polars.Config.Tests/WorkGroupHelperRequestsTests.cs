using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Concurrency;

namespace Polars.Config.Tests;

/// <summary>
/// The requests <see cref="WorkGroup"/> leaves in the thread pool's queue. A loop asks for its helpers one at a time,
/// each that starts asking for the next, so a caller that ran its loop through alone (no helper started) leaves one request, not one per
/// helper it could have had — callers looping over small inputs otherwise filled the pool's queue with tens of
/// thousands of requests that do nothing, ahead of everyone else's work — and that request holds nothing of the
/// caller's. Forked items queue no more helpers at once than may run at once. Seen on a pool with no worker free (the
/// pool's limits are process-wide, hence the serial project); that helpers still come, up to the loop's degree or the
/// budget, on a quiet one.
/// </summary>
public sealed class WorkGroupHelperRequestsTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    [Fact]
    public void A_loop_run_through_by_its_caller_leaves_at_most_one_request()
    {
        const int Loops = 1_000;
        long queued = -1;
        OnOwnThread(() => StarvedPoolTests.OnAFullPool(() =>
        {
            long before = ThreadPool.PendingWorkItemCount;
            long sum = 0;
            for (int loop = 0; loop < Loops; loop++) WorkGroup.For(0, 64, 8, i => Interlocked.Add(ref sum, i));
            queued = ThreadPool.PendingWorkItemCount - before;
            Assert.Equal(Loops * (63L * 64 / 2), sum);
        }));
        // One each (none of them could start); seven each before (a request per helper the degree allows).
        Assert.InRange(queued, 0, Loops);
    }

    [Fact]
    public void A_request_left_in_the_queue_holds_nothing_of_the_caller()
    {
        bool alive = true;
        OnOwnThread(() => StarvedPoolTests.OnAFullPool(() =>
        {
            WeakReference captured = LoopOver();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            alive = captured.IsAlive; // while the loop's request is still queued: no worker was free to run it
        }));
        Assert.False(alive, "the request a loop left in the pool's queue kept what the loop's body captured");

        [MethodImpl(MethodImplOptions.NoInlining)]
        static WeakReference LoopOver()
        {
            var payload = new Payload(new int[1024]);
            WorkGroup.For(0, 64, 8, i => payload.Values[i] = i);
            return new WeakReference(payload);
        }
    }

    [Theory]
    [InlineData(2)]
    [InlineData(4)]
    public void Helpers_come_up_to_the_degree(int degree) => OnOwnThread(() =>
    {
        // Every index waits for all of them to be running: only `degree` threads at work at once get through.
        using var barrier = new Barrier(degree);
        bool[] met = new bool[degree];
        WorkGroup.For(0, degree, degree, i => met[i] = barrier.SignalAndWait(Patience));
        Assert.All(met, Assert.True);
    });

    [Fact]
    public void Helpers_never_exceed_the_degree() => OnOwnThread(() =>
    {
        var lockObject = new Lock();
        int running = 0, most = 0;
        WorkGroup.For(0, 300, 3, _ =>
        {
            lock (lockObject) most = Math.Max(most, ++running);
            Thread.Sleep(1);
            lock (lockObject) running--;
        });
        Assert.InRange(most, 1, 3);
    });

    [Theory]
    [InlineData(2, false)]
    [InlineData(2, true)]
    [InlineData(0, false)]
    [InlineData(0, true)]
    public void Items_their_caller_runs_leave_at_most_as_many_requests_as_may_run_at_once(int threads, bool allForkedFirst)
    {
        const int Items = 1_000;
        long queued = -1;
        OnOwnThread(() => StarvedPoolTests.OnAFullPool(() =>
        {
            // A budget of `threads`, or none (a thread per CPU may run at once).
            var group = threads > 0 ? new WorkGroup(new WorkBudget(threads)) : new WorkGroup();
            long before = ThreadPool.PendingWorkItemCount;
            long sum = 0;
            if (allForkedFirst)
            {
                Work<int>[] items = [.. Enumerable.Range(0, Items).Select(i => group.Fork(() => i))];
                foreach (Work<int> item in items) sum += group.Join(item);
            }
            else
            {
                for (int i = 0; i < Items; i++)
                {
                    int value = i;
                    sum += group.Join(group.Fork(() => value));
                }
            }
            queued = ThreadPool.PendingWorkItemCount - before;
            Assert.Equal(Items * (Items - 1L) / 2, sum);
        }));
        // A request per item before.
        Assert.InRange(queued, 0, threads > 0 ? threads : Environment.ProcessorCount);
    }

    [Fact]
    public void Helpers_never_outnumber_the_items() => OnOwnThread(() =>
    {
        // A quiet pool: the helpers start and take some of the items (rounds of a few, each a little work), the caller
        // the others. However many find more left in the queue (items their caller claimed but did not take out), none
        // asks for another helper unless one was deferred (none here: fewer items at once than a thread per CPU, the
        // most queued at once): a helper per item at most, as before the cap.
        const int Items = 2_000, AtOnce = 2;
        var group = new WorkGroup();
        long before = ThreadPool.CompletedWorkItemCount;
        long sum = 0;
        for (int round = 0; round < Items / AtOnce; round++)
        {
            Work<int>[] items = [.. Enumerable.Range(round * AtOnce, AtOnce).Select(i => group.Fork(() =>
            {
                Thread.SpinWait(2_000);
                return i;
            }))];
            foreach (Work<int> item in items) sum += group.Join(item);
        }
        Thread.Sleep(500); // the helpers asked for start and leave
        long requests = ThreadPool.CompletedWorkItemCount - before;
        Assert.Equal(Items * (Items - 1L) / 2, sum);
        Assert.InRange(requests, 0, Items + Items / 10); // a little room for the pool's other work (timers, the runner)
    });

    [Fact]
    public void Forked_items_get_helpers_up_to_the_budget_round_after_round() => OnOwnThread(() =>
    {
        // The caller runs the first item, helpers the other three: every item waits for all four to be running. The
        // same group again: the helpers of a round, started, make way for the next round's.
        const int Threads = 4;
        var group = new WorkGroup(new WorkBudget(Threads));
        for (int round = 0; round < 3; round++)
        {
            using var barrier = new Barrier(Threads);
            Work<bool>[] items = [.. Enumerable.Range(0, Threads).Select(_ => group.Fork(() => barrier.SignalAndWait(Patience)))];
            Assert.All(items, item => Assert.True(group.Join(item)));
        }
    });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Without_a_budget_helpers_keep_coming_while_items_wait(bool ordered) => OnOwnThread(() =>
    {
        // More items than the requests queued at once (a thread per CPU), each waiting for all to be running: the helper
        // past those is asked for by a helper that starts (an ordered group's too).
        int count = Environment.ProcessorCount + 2;
        var group = new WorkGroup(ordered: ordered);
        using var barrier = new Barrier(count);
        Work<bool>[] items = [.. Enumerable.Range(0, count).Select(_ => group.Fork(() => barrier.SignalAndWait(Patience)))];
        Assert.All(items, item => Assert.True(group.Join(item)));
    });

    // A thread of its own: the caller is no worker of the pool (one would run its own queued requests).
    private static void OnOwnThread(Action check)
    {
        Exception? failure = null;
        var thread = new Thread(() =>
        {
            try
            {
                check();
            }
            catch (Exception e)
            {
                failure = e;
            }
        }) { IsBackground = true, Name = "work group requests test" };
        thread.Start();
        thread.Join();
        if (failure is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
    }

    private sealed record Payload(int[] Values);
}
