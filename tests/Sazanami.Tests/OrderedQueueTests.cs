using Kaminari.Sazanami.Concurrency;

namespace Sazanami.Tests;

/// <summary>What <see cref="OrderedQueue{T}"/> adds to the maps over it (<see cref="OrderedParallelTests"/>): its threads, and a consumer that helps, awaits, or leaves.</summary>
public class OrderedQueueTests
{
    /// <summary>The consumer is one of the threads: a queue of n has at most n - 1 of the pool's.</summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(3, true)]
    public async Task NoMoreThreadsWorkThanAsked(int threads, bool async)
    {
        int running = 0, most = 0, next = 0;
        Lock gate = new();
        using OrderedQueue<int> queue = new(8, threads, help: true, opened: true);
        for (int taken = 0; taken < 200; taken++)
        {
            for (; queue.HasRoom && next < 200; next++)
            {
                int item = next;
                queue.Fork(() =>
                {
                    lock (gate) most = Math.Max(most, ++running);
                    Thread.SpinWait(2000);
                    lock (gate) running--;
                    return item;
                });
            }
            Assert.Equal(taken, async ? await queue.TakeAsync(true) : DualMode.Sync(queue.TakeAsync(false)));
        }
        Assert.Equal(0, queue.Count);
        Assert.InRange(most, 1, threads);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheWindowOpens_AsResultsAreTaken(bool opened)
    {
        using OrderedQueue<int> queue = new(4, opened: opened);
        List<int> forked = [];
        for (int round = 0; round < 4; round++)
        {
            int count = 0;
            for (; queue.HasRoom; count++) queue.Fork(static () => 0);
            forked.Add(count);
            _ = DualMode.Sync(queue.TakeAsync(false));
        }
        Assert.Equal(opened ? [4, 1, 1, 1] : [1, 2, 3, 1], forked);
    }

    /// <summary>Items left behind have run when the queue is disposed; their results are dropped, their failures forgotten.</summary>
    [Fact]
    public void WhatIsLeft_RunsAndIsDropped()
    {
        List<int> dropped = [];
        int ran = 0;
        OrderedQueue<int> queue = new(6, threads: 1, opened: true, dropped: dropped.Add);
        for (int i = 0; i < 6; i++)
        {
            int item = i;
            queue.Fork(() =>
            {
                Interlocked.Increment(ref ran);
                return item == 3 ? throw new IOException("left behind") : item;
            });
        }
        Assert.Equal(0, DualMode.Sync(queue.TakeAsync(false)));
        queue.Dispose();
        Assert.Equal(6, ran);
        Assert.Equal([1, 2, 4, 5], dropped);
        queue.Dispose();
        Assert.Equal(4, dropped.Count);
    }
}
