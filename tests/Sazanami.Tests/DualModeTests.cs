using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Concurrency;

namespace Sazanami.Tests;

/// <summary>A dual-mode sequence stepped through blocking: every item on the caller's thread, its cleanup run however the enumeration ends.</summary>
public class DualModeTests
{
    [Fact]
    public void Blocking_StepsOnTheCallersThread_AndEndsTheSequence()
    {
        int thread = Environment.CurrentManagedThreadId;
        var ended = new StrongBox<bool>();
        List<int> items = [];
        foreach (int item in DualMode.Blocking(Items(5, ended)))
        {
            Assert.Equal(thread, Environment.CurrentManagedThreadId);
            items.Add(item);
        }
        Assert.Equal([0, 1, 2, 3, 4], items);
        Assert.True(ended.Value);
    }

    [Fact]
    public void Blocking_LeftEarly_RunsTheSequencesCleanup()
    {
        var ended = new StrongBox<bool>();
        foreach (int item in DualMode.Blocking(Items(5, ended)))
            if (item == 1) break;
        Assert.True(ended.Value);
    }

    [Fact]
    public void Blocking_Failing_RethrowsAndRunsTheCleanup()
    {
        var ended = new StrongBox<bool>();
        Assert.Throws<InvalidOperationException>(() =>
        {
            foreach (int _ in DualMode.Blocking(Items(5, ended, failAt: 2))) { }
        });
        Assert.True(ended.Value);
    }

    // A sequence written as dual-mode code is with async: false (every await meets a completed task).
    private static async IAsyncEnumerable<int> Items(int count, StrongBox<bool> ended, int failAt = -1)
    {
        try
        {
            for (int i = 0; i < count; i++)
            {
                await DualMode.Delay(TimeSpan.Zero, async: false, CancellationToken.None).ConfigureAwait(false);
                if (i == failAt) throw new InvalidOperationException("failed");
                yield return i;
            }
        }
        finally
        {
            ended.Value = true;
        }
    }
}
