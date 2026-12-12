using Kaminari.Sazanami.Concurrency;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="DedicatedThreads"/>: work off the pool, threads reused, context and failures carried. Run apart from the
/// other tests: the threads are process-wide, and another test's work would take the idle thread this one counts on.
/// </summary>
[Collection(nameof(DedicatedThreadsTests))]
public class DedicatedThreadsTests
{
    [Fact]
    public async Task Work_RunsOffThePool_InTheCallersContext()
    {
        var local = new AsyncLocal<string> { Value = "caller" };
        (bool pool, string? seen) = await DedicatedThreads.Run(() => (Thread.CurrentThread.IsThreadPoolThread, local.Value));
        Assert.False(pool);
        Assert.Equal("caller", seen);
    }

    [Fact]
    public async Task AThreadWhoseWorkEnded_TakesTheNext()
    {
        int first = await DedicatedThreads.Run(() => Environment.CurrentManagedThreadId);
        // Its thread goes idle just after the task completes: the next work finds it (or another idle one).
        await Task.Delay(50);
        int created = DedicatedThreads.Created;
        for (int i = 0; i < 20; i++)
        {
            await DedicatedThreads.Run(() => { });
            await Task.Delay(5);
        }
        Assert.Equal(created, DedicatedThreads.Created);
        Assert.True(first > 0);
    }

    [Fact]
    public async Task WorkThatBlocks_GetsAThreadEach()
    {
        // Eight bodies that wait for one another: they finish only if each has a thread of its own.
        using var all = new CountdownEvent(8);
        Task[] bodies = [.. Enumerable.Range(0, 8).Select(_ => DedicatedThreads.Run(() =>
        {
            all.Signal();
            Assert.True(all.Wait(TimeSpan.FromSeconds(10)), "a body never got a thread");
        }))];
        await Task.WhenAll(bodies);
    }

    [Fact]
    public async Task AFailure_FaultsTheTask_AndTheThreadGoesOn()
    {
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => DedicatedThreads.Run(() => throw new InvalidOperationException("failed")));
        Assert.Equal("failed", e.Message);
        Assert.Equal(42, await DedicatedThreads.Run(() => 42));
    }
}

[CollectionDefinition(nameof(DedicatedThreadsTests), DisableParallelization = true)]
public sealed class DedicatedThreadsCollection;
