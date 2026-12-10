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

    [Fact]
    public async Task DisposeAsync_AwaitsTheItemsStarted_WithoutHoldingTheConsumersThread()
    {
        // An item started ahead that ends only when let go (it ignores the cancellation): the disposal's task waits for
        // it, the call returns at once, and the item's result is disposed once it ends.
        List<int> disposed = [];
        var go = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int started = 0;
        var window = new OrderedWindow<Result>(4, async (i, _) =>
        {
            Interlocked.Increment(ref started);
            if (i > 0) await go.Task;
            return new Result(i, disposed);
        }, window: 4, size: _ => 1, budget: long.MaxValue, async: true, opened: true);
        (await window.TakeAsync(0)).Dispose();
        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref started) == 4, TimeSpan.FromSeconds(10)));
        ValueTask disposing = window.DisposeAsync();
        Assert.False(disposing.IsCompleted);
        go.SetResult();
        await disposing;
        Assert.Equal([0, 1, 2, 3], disposed.Order());
        await window.DisposeAsync(); // once is enough
        var blocking = new OrderedWindow<Result>(2, (i, _) => ValueTask.FromResult(new Result(i, disposed)), 2, _ => 0, 0, async: false);
        Assert.True(blocking.DisposeAsync().IsCompletedSuccessfully);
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

    private sealed class Nothing : IDisposable
    {
        public static readonly Nothing Instance = new();

        public void Dispose() { }
    }

    // Blocking, every item made by the consumer, the window grown as each item is found (a stream): the bytes this
    // thread allocated.
    private static long AllocatedReadingAStream(int items)
    {
        using var window = new OrderedWindow<Nothing>(0, (_, _) => ValueTask.FromResult(Nothing.Instance), window: 4,
            size: _ => 1, budget: long.MaxValue, async: false, helpers: NoHelper());
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < items; i++)
        {
            window.Grow(i + 8);
            window.Take(i);
        }
        return GC.GetAllocatedBytesForCurrentThread() - before;
    }

    [Fact]
    public void Growing_per_item_costs_the_same_per_item_however_long_the_stream()
    {
        AllocatedReadingAStream(1_000); // warm
        long few = AllocatedReadingAStream(4_000), many = AllocatedReadingAStream(16_000);
        // Four times the items, about four times the bytes (a slot array per item grown to it would be sixteen).
        Assert.True(many <= 5 * few, $"4,000 items: {few:N0} bytes; 16,000 items: {many:N0} bytes.");
    }

    [Fact]
    public async Task Growing_starts_no_item_past_those_known_and_keeps_the_order()
    {
        List<int> made = [];
        const int Items = 40;
        using (var window = new OrderedWindow<Result>(1, (i, _) =>
               {
                   lock (Gate) made.Add(i);
                   return ValueTask.FromResult(new Result(i, []));
               }, window: 8, size: _ => 1, budget: long.MaxValue, async: true, opened: true))
        {
            // Found two ahead of the consumer: the ring widens (1, 3, 6, 8 slots) while items started are in it.
            for (int i = 0; i < Items; i++)
            {
                window.Grow(Math.Min(Items, i + 3));
                using Result result = await window.TakeAsync(i);
                Assert.Equal(i, result.Item);
            }
        }
        Assert.Equal(Enumerable.Range(0, Items), made.Order());
    }

    [Fact]
    public void Items_are_taken_in_order_each_once()
    {
        using var window = new OrderedWindow<Result>(4, (i, _) => ValueTask.FromResult(new Result(i, [])), 2, _ => 0, 0, async: false,
            helpers: NoHelper());
        Assert.Equal("Items are taken in order: item 0 comes before item 1.", Assert.Throws<InvalidOperationException>(() => window.Take(1)).Message);
        window.Take(0).Dispose();
        Assert.Equal("Item 0 was taken already.", Assert.Throws<InvalidOperationException>(() => window.Take(0)).Message);
        for (int i = 1; i < 4; i++) window.Take(i).Dispose();
        Assert.Throws<ArgumentOutOfRangeException>(() => window.Take(4));
    }
}
