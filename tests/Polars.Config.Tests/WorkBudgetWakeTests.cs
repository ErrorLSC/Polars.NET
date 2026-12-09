using Kaminari.Sazanami.Concurrency;

namespace Polars.Config.Tests;

/// <summary>
/// A group whose helper found every slot of its budget taken waits in the budget, and the next slot freed wakes it: its
/// items run on a helper without anyone joining them. Groups of units (a read's window) are woken before the others, and
/// a helper of another group makes way for one waiting between its items, its own group woken again after. Helper
/// timing depends on the pool's workers, hence the serial project.
/// </summary>
public sealed class WorkBudgetWakeTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    // Long enough for a helper of a quiet pool to start and find the budget full.
    private const int Settle = 200;

    [Fact]
    public void A_slot_freed_wakes_a_group_its_helper_found_full() => OnOwnThread(() =>
    {
        var budget = new WorkBudget(1);
        Assert.True(budget.TryEnter()); // the only slot: the helper asked for the item is refused
        var group = new WorkGroup(budget);
        bool onHelper = false;
        Work item = group.Fork(() => onHelper = group.OnHelper);
        Assert.True(SpinWait.SpinUntil(() => budget.GroupsWaiting == 1, Patience), "the group never waited for a slot");
        Thread.Sleep(Settle);
        Assert.False(item.IsDone);
        budget.Exit();
        // Not joined: a helper woken by the slot freed runs it (before, it waited for its joiner).
        Assert.True(SpinWait.SpinUntil(() => item.IsDone, Patience), "no helper ran the item once a slot was free");
        Assert.True(onHelper);
        Assert.Equal(0, budget.GroupsWaiting);
    });

    [Fact]
    public void A_group_of_units_is_woken_before_a_group_refused_earlier() => OnOwnThread(() =>
    {
        var budget = new WorkBudget(1);
        Assert.True(budget.TryEnter());
        var decodes = new WorkGroup(budget);
        var units = new WorkGroup(budget, units: true);
        int ran = 0, decodeRan = 0, unitRan = 0;
        Work decode = decodes.Fork(() => decodeRan = Interlocked.Increment(ref ran));
        Assert.True(SpinWait.SpinUntil(() => budget.GroupsWaiting == 1, Patience), "the decodes never waited for a slot");
        Work unit = units.Fork(() => unitRan = Interlocked.Increment(ref ran));
        Assert.True(SpinWait.SpinUntil(() => budget.UnitsWaiting, Patience), "the units never waited for a slot");
        budget.Exit();
        // One slot: the units' helper first, the decodes' once it frees the slot.
        Assert.True(SpinWait.SpinUntil(() => unit.IsDone && decode.IsDone, Patience), "no helper ran the items once a slot was free");
        Assert.Equal(1, unitRan);
        Assert.Equal(2, decodeRan);
    });

    [Fact]
    public void A_helper_makes_way_for_a_group_of_units_between_its_items() => OnOwnThread(() =>
    {
        var budget = new WorkBudget(1);
        Assert.True(budget.TryEnter());
        var decodes = new WorkGroup(budget);
        var units = new WorkGroup(budget, units: true);
        using var gate = new ManualResetEventSlim();
        int ran = 0, unitRan = 0;
        int[] decodeRan = new int[3];
        // Forked one at a time, each helper asked for refused (and gone) before the next fork: the decodes' only helper
        // is the one the freed slot wakes.
        Work[] items = new Work[decodeRan.Length];
        for (int i = 0; i < items.Length; i++)
        {
            int index = i;
            items[i] = decodes.Fork(() =>
            {
                if (index == 0) gate.Wait(Patience);
                decodeRan[index] = Interlocked.Increment(ref ran);
            });
            Assert.True(SpinWait.SpinUntil(() => budget.GroupsWaiting == 1, Patience), "the decodes never waited for a slot");
            Thread.Sleep(Settle);
        }
        budget.Exit(); // the decodes' helper takes it and runs the first item, held at the gate
        Assert.True(SpinWait.SpinUntil(() => !budget.HasFree, Patience), "no helper took the slot");
        Work unit = units.Fork(() => unitRan = Interlocked.Increment(ref ran));
        Assert.True(SpinWait.SpinUntil(() => budget.UnitsWaiting, Patience), "the units never waited for a slot");
        gate.Set();
        // Not joined: the decodes' helper frees its slot for the unit after the first item, and the decodes left run on
        // a helper once the unit is done (their group waits for the slot again).
        Assert.True(SpinWait.SpinUntil(() => unit.IsDone && items.All(static item => item.IsDone), Patience), "no helper ran the items left");
        Assert.Equal(1, decodeRan[0]);
        Assert.Equal(2, unitRan);
        Assert.Equal([3, 4], decodeRan[1..]);
    });

    [Fact]
    public void A_group_queued_while_a_slot_is_free_is_woken_at_once()
    {
        // The slot freed between a helper's refusal and its group's queueing found no group to wake: the queueing wakes
        // one itself (this group, with nothing waiting, leaves the queue).
        var budget = new WorkBudget(1);
        var group = new WorkGroup(budget);
        budget.Park(group, recheck: true);
        Assert.Equal(0, budget.GroupsWaiting);
    }

    [Fact]
    public void A_slot_freed_wakes_the_first_group_still_waiting_past_those_with_nothing_left() => OnOwnThread(() =>
    {
        var budget = new WorkBudget(1);
        Assert.True(budget.TryEnter());
        var done = new WorkGroup(budget);
        var waiting = new WorkGroup(budget);
        Work first = done.Fork(() => { });
        Assert.True(SpinWait.SpinUntil(() => budget.GroupsWaiting == 1, Patience), "the first group never waited for a slot");
        done.Join(first); // run here (counted over the budget): its group waits on with nothing left, and nothing is woken
        bool onHelper = false;
        Work item = waiting.Fork(() => onHelper = waiting.OnHelper);
        Assert.True(SpinWait.SpinUntil(() => budget.GroupsWaiting == 2, Patience), "the second group never waited for a slot");
        budget.Exit();
        // The first group, woken, finds nothing to do: the wake goes on to the second.
        Assert.True(SpinWait.SpinUntil(() => item.IsDone, Patience), "the wake stopped at a group with nothing left");
        Assert.True(onHelper);
        Assert.Equal(0, budget.GroupsWaiting);
    });

    [Fact]
    public void A_budget_of_no_slots_never_wakes_a_helper() => OnOwnThread(() =>
    {
        // A writer's timing that does all its work when it drains: no helper is asked for, the group never waits for a
        // slot, and the slot its joiner frees wakes nothing; the joiner runs every item.
        var budget = new WorkBudget(0);
        var group = new WorkGroup(budget);
        bool onHelper = false;
        Work first = group.Fork(() => onHelper |= group.OnHelper);
        Work second = group.Fork(() => onHelper |= group.OnHelper);
        Thread.Sleep(Settle);
        group.Join(first, help: false);
        Thread.Sleep(Settle);
        Assert.False(second.IsDone);
        Assert.Equal(0, budget.GroupsWaiting);
        group.Join(second);
        Assert.False(onHelper);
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
        }) { IsBackground = true, Name = "work budget wake test" };
        thread.Start();
        thread.Join();
        if (failure is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
    }
}
