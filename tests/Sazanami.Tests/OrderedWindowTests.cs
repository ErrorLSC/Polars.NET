using Kaminari.Sazanami.Concurrency;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="OrderedWindow{T}"/>: items in order, a bounded window, results never taken disposed; blocking, a consumer
/// no helper of the pool can help makes every item itself, and the items it never needed never run.
/// </summary>
public class OrderedWindowTests
{
    private static readonly Lock Gate = new();

    private sealed class Result(int item, List<int> disposed) : IDisposable
    {
        public int Item { get; } = item;

        public void Dispose()
        {
            lock (Gate) disposed.Add(Item);
        }
    }

    [Fact]
    public async Task Results_ComeInOrder_AndThoseNotTakenAreDisposed()
    {
        List<int> disposed = [];
        int started = 0;
        using (var window = new OrderedWindow<Result>(20, (i, _) =>
               {
                   Interlocked.Increment(ref started);
                   return ValueTask.FromResult(new Result(i, disposed));
               }, window: 4, size: _ => 1, budget: long.MaxValue, async: true))
        {
            for (int i = 0; i < 6; i++)
            {
                using Result result = await window.TakeAsync(i);
                Assert.Equal(i, result.Item);
            }
            // The window opens 1, 2, 4 items ahead: items 0 to 8 are on the pool (waited for: one not running yet when
            // the window is disposed would be canceled, never started).
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref started) == 9, TimeSpan.FromSeconds(10)));
        }
        // Six taken (disposed by the consumer), the rest started ahead disposed by the window, nothing past the window started.
        Assert.Equal(9, started);
        Assert.Equal(Enumerable.Range(0, started), disposed.Order());
    }

    [Fact]
    public async Task TheBudget_LimitsTheItemsAhead_ButTheNextAlwaysStarts()
    {
        int running = 0, most = 0;
        using var window = new OrderedWindow<Result>(12, async (i, _) =>
        {
            int now = Interlocked.Increment(ref running);
            lock (Gate) most = Math.Max(most, now);
            await Task.Delay(5);
            Interlocked.Decrement(ref running);
            return new Result(i, []);
        }, window: 8, size: _ => 100, budget: 250, async: true);
        for (int i = 0; i < 12; i++) (await window.TakeAsync(i)).Dispose();
        Assert.InRange(most, 1, 3);
    }

    [Fact]
    public async Task TakingAfterDispose_Throws()
    {
        var window = new OrderedWindow<Result>(3, (i, _) => ValueTask.FromResult(new Result(i, [])), 2, _ => 0, 0, async: true);
        (await window.TakeAsync(0)).Dispose();
        window.Dispose();
        window.Dispose();
        Assert.Throws<ObjectDisposedException>(() => { _ = window.TakeAsync(1); return 0; });
        var blocking = new OrderedWindow<Result>(3, (i, _) => ValueTask.FromResult(new Result(i, [])), 2, _ => 0, 0, async: false);
        Assert.Throws<InvalidOperationException>(() => { _ = blocking.TakeAsync(0); });
        blocking.Take(0).Dispose();
        blocking.Dispose();
        Assert.Throws<ObjectDisposedException>(() => blocking.Take(1));
    }

    /// <summary>A budget of one helper, taken: no helper of the pool can start.</summary>
    private static WorkBudget NoHelper()
    {
        var budget = new WorkBudget(1);
        Assert.True(budget.TryEnter());
        return budget;
    }

    [Fact]
    public void Blocking_with_no_helper_the_consumer_makes_every_item_itself_in_order()
    {
        List<int> disposed = [];
        int consumer = Environment.CurrentManagedThreadId;
        List<int> threads = [];
        using (var window = new OrderedWindow<Result>(20, (i, _) =>
               {
                   lock (Gate) threads.Add(Environment.CurrentManagedThreadId);
                   return ValueTask.FromResult(new Result(i, disposed));
               }, window: 4, size: _ => 1, budget: long.MaxValue, async: false, helpers: NoHelper()))
        {
            for (int i = 0; i < 6; i++)
            {
                using Result result = window.Take(i);
                Assert.Equal(i, result.Item);
            }
        }
        // Made here, the six taken alone: the items started ahead were never needed, so never run (nothing to dispose).
        Assert.Equal(Enumerable.Repeat(consumer, 6), threads);
        Assert.Equal(Enumerable.Range(0, 6), disposed.Order());
    }

    [Fact]
    public void Blocking_a_failure_reaches_the_consumer_as_thrown_and_what_helpers_made_is_disposed()
    {
        List<int> disposed = [];
        var window = new OrderedWindow<Result>(10, (i, _) => i == 3
            ? throw new InvalidDataException("item 3")
            : ValueTask.FromResult(new Result(i, disposed)), window: 8, size: _ => 1, budget: long.MaxValue, async: false, opened: true);
        for (int i = 0; i < 3; i++) window.Take(i).Dispose();
        Assert.Equal("item 3", Assert.Throws<InvalidDataException>(() => window.Take(3)).Message);
        window.Dispose();
        // Every item made was disposed once: those taken by the consumer, the rest (made by helpers or by the consumer
        // while it waited) by the window.
        Assert.Equal(disposed.Distinct().Count(), disposed.Count);
        Assert.Subset(Enumerable.Range(0, 10).Where(i => i != 3).ToHashSet(), disposed.ToHashSet());
        Assert.Superset(Enumerable.Range(0, 3).ToHashSet(), disposed.ToHashSet());
    }
}
