using System.Collections.Concurrent;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="OrderedUnits{TGroup, TResult}"/> over a made-up source (no file): results in order, groups after groups
/// (those that find their units as they go included, and those with none); the window's limits; failures in order (a
/// plan's, a unit's, a group's finding, a group's own); early stops and disposal freeing what was not taken; results
/// that keep their group; planning bounded by rows; the last units told so. Every case in each mode: asynchronous,
/// blocking with helpers of the pool, and blocking with none (the consumer runs every item itself).
/// </summary>
public class OrderedUnitsTests
{
    /// <summary>A group of <c>units</c> units (found <c>step</c> at a time when it grows), failing as asked.</summary>
    private sealed class Group(int index, int units, Probe probe, int step = 0, int failFindingAt = -1, int failAt = -1) : UnitGroup(index)
    {
        private int _found = step > 0 ? 0 : units;

        public int Freed;

        public override (int Found, bool Over) Progress
        {
            get
            {
                int found = Volatile.Read(ref _found);
                bool over = found >= units || failAt >= 0 && found >= failAt;
                return (Math.Min(found, failAt >= 0 ? failAt : units), over);
            }
        }

        public override Exception? Failure => failAt >= 0 && Progress.Over ? new InvalidDataException($"group {Index} damaged") : null;

        public override ValueTask FindAsync(int wanted, bool async, CancellationToken cancellationToken)
        {
            ValueTask<RequestGate.Lease> entering = async && probe.Gate is { } gate ? gate.EnterAsync(Index, cancellationToken) : default;
            if (!async)
            {
                Find(probe.Gate?.Enter(Index, cancellationToken) ?? default, async: false);
                return ValueTask.CompletedTask;
            }
            return new ValueTask(Task.Run(async () => Find(await entering, async: true), CancellationToken.None));

            void Find(RequestGate.Lease lease, bool async)
            {
                using (lease)
                {
                    Assert.Equal(0, Volatile.Read(ref Freed)); // never freed while it finds units
                    Pause(1, async);
                    int found = Volatile.Read(ref _found);
                    if (failFindingAt >= 0 && found >= failFindingAt) throw new IOException($"group {Index} unreadable");
                    Volatile.Write(ref _found, Math.Min(units, found + step)); // a step at a time, whatever is wanted
                }
            }
        }

        public override long UnitBytes(int unit) => probe.Bytes;

        public override long UnitRows(int unit) => probe.Rows;

        protected override void Free() => Interlocked.Increment(ref Freed);
    }

    /// <summary>A result: its group and unit (-1: a group's empty result), disposed once.</summary>
    private sealed class Result(int group, int unit, Probe probe) : IDisposable
    {
        public int Group => group;

        public int Unit => unit;

        public bool Disposed { get; private set; }

        public override string ToString() => $"{group}.{unit}";

        public void Dispose()
        {
            Assert.False(Disposed);
            Disposed = true;
            Interlocked.Increment(ref probe.ResultsDisposed);
        }
    }

    private sealed class Probe(params (int Units, int Step, int FailFindingAt, int FailAt)[] groups) : IUnitSource<Group, Result>
    {
        private int _next, _running;
        public readonly ConcurrentDictionary<int, Group> Planned = [];
        public readonly ConcurrentBag<Result> Made = [];
        public int ResultsDisposed, MostRunning, Plans, Lasts;
        public long Bytes = 1, Rows = -1;
        public int FailPlanAt = -1, FailUnitOf = -1, KeepUnitOf = -1;
        public bool PlannedAtOnce; // plans complete before the window sees them
        public RequestGate? Gate;  // plans, findings and units entered by their group's order

        public bool GroupsLeft => _next < groups.Length;

        public int? NextGroup() => _next < groups.Length ? _next++ : null;

        public ValueTask<Group> Plan(int group, bool async, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Plans);
            if (PlannedAtOnce)
            {
                var (count, every, failFinding, fail) = groups[group];
                return ValueTask.FromResult(Planned[group] = new Group(group, count, this, every, failFinding, fail));
            }
            if (!async) return ValueTask.FromResult(Make(Gate?.Enter(group, cancellationToken) ?? default, async: false));
            ValueTask<RequestGate.Lease> entering = Gate?.EnterAsync(group, cancellationToken) ?? default; // in order, under the window's lock
            return new ValueTask<Group>(Task.Run(async () => Make(await entering, async: true), CancellationToken.None));

            Group Make(RequestGate.Lease lease, bool async)
            {
                using (lease)
                {
                    Pause(1, async);
                    if (group == FailPlanAt) throw new InvalidOperationException($"plan {group}");
                    var (units, step, failFindingAt, failAt) = groups[group];
                    return Planned[group] = new Group(group, units, this, step, failFindingAt, failAt);
                }
            }
        }

        public ValueTask<Result> Start(Group group, int unit, bool last, bool async, CancellationToken cancellationToken)
        {
            if (last) Interlocked.Increment(ref Lasts);
            Assert.Equal(0, Volatile.Read(ref group.Freed)); // never freed while its units are read
            if (!async) return ValueTask.FromResult(Read(Gate?.Enter(group.Index, cancellationToken) ?? default, async: false));
            return new ValueTask<Result>(Task.Run(async () =>
                Read(Gate is { } gate ? await gate.EnterAsync(group.Index, cancellationToken) : default, async: true), cancellationToken));

            Result Read(RequestGate.Lease lease, bool async)
            {
                using (lease)
                {
                    int now = Interlocked.Increment(ref _running);
                    InterlockedMax(ref MostRunning, now);
                    try
                    {
                        Pause(unit % 3 == 0 ? 3 : 0, async); // later units may finish first
                        if (group.Index == FailUnitOf && unit == 1) throw new InvalidOperationException($"unit {group.Index}.1");
                        var result = new Result(group.Index, unit, this);
                        Made.Add(result);
                        return result;
                    }
                    finally
                    {
                        Interlocked.Decrement(ref _running);
                    }
                }
            }
        }

        public Result Empty(Group group)
        {
            var result = new Result(group.Index, -1, this);
            Made.Add(result);
            return result;
        }

        public bool Keeps(Result result) => result.Group == KeepUnitOf;

        private static void InterlockedMax(ref int target, int value)
        {
            int seen;
            while (value > (seen = Volatile.Read(ref target)) && Interlocked.CompareExchange(ref target, value, seen) != seen) { }
        }
    }

    /// <summary>Work that takes a while: a thread held (blocking: an item runs to its end where it started), else a sleep.</summary>
    private static void Pause(int milliseconds, bool async)
    {
        if (milliseconds > 0) Thread.Sleep(milliseconds);
        else if (async) Thread.Yield();
    }

    private static readonly OrderedUnitsLimits Limits = new(Ahead: 4, Bytes: long.MaxValue, Groups: 3);

    private static readonly string[] AllModes = ["async", "blocking", "blocking alone"];

    public static TheoryData<string> Modes => [.. AllModes];

    /// <summary>A window in <paramref name="mode"/>: asynchronous; blocking; blocking with no helper of the pool.</summary>
    private static OrderedUnits<Group, Result> Window(Probe probe, OrderedUnitsLimits limits, string mode) =>
        new(probe, limits, async: mode == "async", helpers: mode == "blocking alone" ? new WorkBudget(0) : null);

    /// <summary>The next result: awaited, or (blocking) taken on this thread.</summary>
    private static async Task<Result?> Next(OrderedUnits<Group, Result> window, string mode) => mode == "async" ? await window.NextAsync() : window.Next();

    /// <summary>Every result in order (failures caught), each disposed after it is taken; the groups' indices as taken.</summary>
    private static async Task<(List<string> Taken, Exception? Error)> Drain(OrderedUnits<Group, Result> window, string mode, int stopAfter = int.MaxValue)
    {
        List<string> taken = [];
        try
        {
            while (taken.Count < stopAfter && await Next(window, mode) is { } result)
            {
                taken.Add(result.ToString());
                result.Dispose();
            }
            return (taken, null);
        }
        catch (Exception e)
        {
            return (taken, e);
        }
    }

    private static IEnumerable<string> Units(int group, int count) => Enumerable.Range(0, count).Select(u => $"{group}.{u}");

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Results_ComeInOrder_GroupsAfterGroups_AsTheirUnitsAreFound(string mode)
    {
        // Fixed groups, a group of none, groups that find their units 2 or 1 at a time (one ending exactly on a step).
        var probe = new Probe((3, 0, -1, -1), (0, 0, -1, -1), (7, 2, -1, -1), (4, 2, -1, -1), (2, 1, -1, -1), (0, 3, -1, -1), (5, 0, -1, -1));
        var window = Window(probe, Limits, mode);
        var (taken, error) = await Drain(window, mode);
        await window.DisposeAsync();
        Assert.Null(error);
        Assert.Equal([.. Units(0, 3), "1.-1", .. Units(2, 7), .. Units(3, 4), .. Units(4, 2), "5.-1", .. Units(6, 5)], taken);
        Assert.All(probe.Planned.Values, g => Assert.Equal(1, g.Freed));
        Assert.Equal(probe.Made.Count, probe.ResultsDisposed);
        Assert.InRange(window.Peak.Units, 1, Limits.Ahead);
        Assert.InRange(window.Peak.Groups, 1, Limits.Groups);
        Assert.InRange(probe.MostRunning, 1, Limits.Ahead);
    }

    /// <summary>
    /// Groups planned before the window sees their plans (joined in the same fill that planned them): a group finding its
    /// units starts finding when it joins, so the consumer always has something to wait for (many windows: a race).
    /// </summary>
    [Theory]
    [MemberData(nameof(Modes))]
    public async Task GroupsJoiningAtOnce_FindTheirUnits(string mode)
    {
        for (int round = 0; round < 40; round++)
        {
            var probe = new Probe((3, 1, -1, -1), (0, 2, -1, -1), (4, 2, -1, -1)) { PlannedAtOnce = true };
            await using var window = Window(probe, Limits with { Groups = 1 }, mode);
            var (taken, error) = await Drain(window, mode);
            Assert.Null(error);
            Assert.Equal([.. Units(0, 3), "1.-1", .. Units(2, 4)], taken);
        }
    }

    /// <summary>A window that grows starts one unit, then two, then four, and plans no more groups than that: a consumer that stops early leaves little undone.</summary>
    [Theory]
    [MemberData(nameof(Modes))]
    public async Task AWindowThatGrows_BeginsWithOneUnit(string mode)
    {
        // Units of one group; groups of a unit each, some of none; groups that find their units as they go.
        foreach ((int, int, int, int)[] groups in ((int, int, int, int)[][])[[(40, 0, -1, -1)], [.. Enumerable.Range(0, 40).Select(static g => (g % 5 == 3 ? 0 : 1, 0, -1, -1))], [(9, 2, -1, -1), (0, 1, -1, -1), (20, 3, -1, -1)]])
        {
            foreach (int stop in (int[])[1, 2, 3, int.MaxValue])
            {
                var probe = new Probe(groups);
                var window = Window(probe, Limits with { Ahead = 8, Groups = 16, Grows = true }, mode);
                var (taken, error) = await Drain(window, mode, stop);
                await window.DisposeAsync();
                Assert.Null(error);
                string[] all = [.. groups.Index().SelectMany(static g => g.Item.Item1 == 0 ? [$"{g.Index}.-1"] : Units(g.Index, g.Item.Item1))];
                Assert.Equal(all.Take(stop), taken);
                int most = stop > 3 ? 8 : 1 << stop;
                Assert.InRange(window.Peak.Units, 1, most);
                Assert.InRange(window.Peak.Groups, 1, most);
                Assert.All(probe.Planned.Values, static g => Assert.Equal(1, g.Freed));
                Assert.Equal(probe.Made.Count, probe.ResultsDisposed);
            }
        }
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task TheBytes_LimitTheUnitsAhead_ButTheNextAlwaysStarts(string mode)
    {
        var probe = new Probe((12, 0, -1, -1), (12, 0, -1, -1)) { Bytes = 100 };
        var window = Window(probe, Limits with { Ahead = 8, Bytes = 250 }, mode);
        var (taken, error) = await Drain(window, mode);
        await window.DisposeAsync();
        Assert.Null(error);
        Assert.Equal(24, taken.Count);
        Assert.InRange(window.Peak.Bytes, 100, 300); // two ahead within the budget, the next beyond it
        Assert.InRange(probe.MostRunning, 1, 3);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Failures_ComeInOrder_AfterTheResultsBefore(string mode)
    {
        // A plan's failure: when its group is reached.
        var plan = new Probe((2, 0, -1, -1), (2, 0, -1, -1), (2, 0, -1, -1)) { FailPlanAt = 1 };
        await using (var window = Window(plan, Limits, mode))
        {
            var (taken, error) = await Drain(window, mode);
            Assert.Equal(Units(0, 2), taken);
            Assert.Equal("plan 1", Assert.IsType<InvalidOperationException>(error).Message);
        }

        // A unit's failure: when it is taken.
        var unit = new Probe((2, 0, -1, -1), (3, 0, -1, -1)) { FailUnitOf = 1 };
        await using (var window = Window(unit, Limits, mode))
        {
            var (taken, error) = await Drain(window, mode);
            Assert.Equal([.. Units(0, 2), "1.0"], taken);
            Assert.Equal("unit 1.1", Assert.IsType<InvalidOperationException>(error).Message);
        }

        // A group failing to find its units (the store, say): after the units it found, before the groups after it.
        var finding = new Probe((1, 0, -1, -1), (9, 2, 4, -1), (2, 0, -1, -1));
        await using (var window = Window(finding, Limits, mode))
        {
            var (taken, error) = await Drain(window, mode);
            Assert.Equal([.. Units(0, 1), .. Units(1, 4)], taken);
            Assert.Equal("group 1 unreadable", Assert.IsType<IOException>(error).Message);
        }

        // A group's own failure (a damaged stream): after the units before it.
        var damaged = new Probe((9, 2, -1, 5), (2, 0, -1, -1));
        await using (var window = Window(damaged, Limits, mode))
        {
            var (taken, error) = await Drain(window, mode);
            Assert.Equal(Units(0, 5), taken);
            Assert.Equal("group 0 damaged", Assert.IsType<InvalidDataException>(error).Message);
        }
        foreach (Probe probe in (Probe[])[plan, unit, finding, damaged])
        {
            Assert.All(probe.Planned.Values, g => Assert.Equal(1, g.Freed));
            Assert.Equal(probe.Made.Count, probe.ResultsDisposed);
        }
    }

    public static TheoryData<string, int> Stops
    {
        get
        {
            TheoryData<string, int> stops = [];
            foreach (string mode in AllModes)
            {
                foreach (int stopAfter in (int[])[1, 5, 13]) stops.Add(mode, stopAfter);
            }
            return stops;
        }
    }

    /// <summary>A consumer that stops early: the results started and not taken are freed, and every group planned.</summary>
    [Theory]
    [MemberData(nameof(Stops))]
    public async Task Disposing_FreesWhatWasNotTaken(string mode, int stopAfter)
    {
        var probe = new Probe((6, 0, -1, -1), (40, 3, -1, -1), (6, 0, -1, -1), (6, 2, -1, -1));
        var window = Window(probe, Limits, mode);
        var (taken, _) = await Drain(window, mode, stopAfter);
        await window.DisposeAsync();
        Assert.Equal(stopAfter, taken.Count);
        Assert.All(probe.Planned.Values, g => Assert.Equal(1, g.Freed));
        Assert.Equal(probe.Made.Count, probe.ResultsDisposed);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => Next(window, mode)); // nothing more once disposed
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task AResultThatKeepsItsGroup_HoldsIt_UntilReleased(string mode)
    {
        var probe = new Probe((2, 0, -1, -1), (1, 0, -1, -1)) { KeepUnitOf = 0 };
        await using var window = Window(probe, Limits, mode);
        Result first = (await Next(window, mode))!;
        probe.Planned[0].Release();
        Assert.Equal(0, probe.Planned[0].Freed); // released, but a unit of it is still to be taken
        Result second = (await Next(window, mode))!;
        Assert.Equal(0, probe.Planned[0].Freed); // its last unit taken, but kept
        probe.Planned[0].Release();
        Assert.Equal(1, probe.Planned[0].Freed);
        first.Dispose();
        second.Dispose();
        Assert.Equal("1.0", (await Next(window, mode))!.ToString());
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task RowsToPlan_StopPlanning_AndTheLastUnitsAreToldSo(string mode)
    {
        // Rows count once a group joins: one group at a time, the second passes 500 rows and no third is planned.
        var bounded = new Probe([.. Enumerable.Repeat((4, 0, -1, -1), 10)]) { Rows = 100 };
        await using (var window = Window(bounded, Limits with { Groups = 1, RowsToPlan = 500 }, mode))
        {
            var (taken, error) = await Drain(window, mode);
            Assert.Null(error);
            Assert.Equal([.. Units(0, 4), .. Units(1, 4)], taken);
        }
        Assert.Equal(2, bounded.Plans);

        var told = new Probe((3, 0, -1, -1), (4, 0, -1, -1));
        await using (var window = Window(told, Limits with { FewUnits = 2 }, mode))
        {
            var (taken, error) = await Drain(window, mode);
            Assert.Null(error);
            Assert.Equal(7, taken.Count);
        }
        Assert.Equal(2, told.Lasts); // the last two units started once no group was left
    }

    /// <summary>
    /// A request gate of one place: blocking, an item enters it only once it runs (never while it waits to start), so
    /// the consumer running the item it needs is never kept out by one no thread runs.
    /// </summary>
    [Theory]
    [MemberData(nameof(Modes))]
    public async Task ARequestGateOfOnePlace_LetsEveryModeFinish(string mode)
    {
        var probe = new Probe((3, 0, -1, -1), (5, 2, -1, -1), (0, 0, -1, -1), (4, 0, -1, -1)) { Gate = new RequestGate(1) };
        await using var window = Window(probe, Limits, mode);
        var (taken, error) = await Drain(window, mode);
        Assert.Null(error);
        Assert.Equal([.. Units(0, 3), .. Units(1, 5), "2.-1", .. Units(3, 4)], taken);
        Assert.Equal(1, probe.Gate.PeakInside);
    }
}
