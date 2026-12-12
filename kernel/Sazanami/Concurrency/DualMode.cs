namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// The synchronous side of dual-mode code: one implementation, written as an async method that takes
/// <c>bool async</c>, serves both the async API (<c>async: true</c>) and the blocking one (<c>async: false</c>). With
/// <c>async: false</c> every await inside meets a task that is already done, so the call completes on the caller's
/// thread and never waits on the thread pool; these helpers take its result.
/// </summary>
public static class DualMode
{
    /// <summary>The result of a dual-mode call made with <c>async: false</c>.</summary>
    public static T Sync<T>(ValueTask<T> task) => task.IsCompletedSuccessfully ? task.Result : task.AsTask().GetAwaiter().GetResult();

    /// <summary>Completes a dual-mode call made with <c>async: false</c>, rethrowing its exception.</summary>
    public static void Sync(ValueTask task)
    {
        if (task.IsCompletedSuccessfully) return;
        task.AsTask().GetAwaiter().GetResult();
    }

    /// <summary>
    /// Waits <paramref name="delay"/>: on a timer, or (<paramref name="async"/> false) blocking the thread. A cancellation
    /// ends either wait early with <see cref="OperationCanceledException"/>.
    /// </summary>
    public static ValueTask Delay(TimeSpan delay, bool async, CancellationToken cancellationToken)
    {
        if (async) return new ValueTask(Task.Delay(delay, cancellationToken));
        if (cancellationToken.CanBeCanceled)
        {
            if (cancellationToken.WaitHandle.WaitOne(delay)) cancellationToken.ThrowIfCancellationRequested();
        }
        else if (delay > TimeSpan.Zero)
        {
            Thread.Sleep(delay);
        }
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// The items of either source as one asynchronous sequence: with <paramref name="async"/> the asynchronous one;
    /// without, <paramref name="blocking"/>, each step done on the calling thread (its task complete when it returns), so
    /// one <c>await foreach</c> serves both modes.
    /// </summary>
    public static IAsyncEnumerable<T> Enumerate<T>(bool async, Func<IEnumerable<T>> blocking, Func<IAsyncEnumerable<T>> asynchronous) =>
        async ? asynchronous() : new BlockingSource<T>(blocking());

    /// <summary>
    /// A dual-mode sequence made with <c>async: false</c> as a blocking one: each step taken on the calling thread (its
    /// task complete when it returns), the enumerator disposed when the enumeration ends or is left.
    /// </summary>
    public static IEnumerable<T> Blocking<T>(IAsyncEnumerable<T> steps)
    {
        IAsyncEnumerator<T> items = steps.GetAsyncEnumerator();
        try
        {
            while (Sync(items.MoveNextAsync())) yield return items.Current;
        }
        finally
        {
            Sync(items.DisposeAsync());
        }
    }

    private sealed class BlockingSource<T>(IEnumerable<T> items) : IAsyncEnumerable<T>
    {
        public IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default) => new Enumerator(items.GetEnumerator());

        private sealed class Enumerator(IEnumerator<T> items) : IAsyncEnumerator<T>
        {
            public T Current => items.Current;

            public ValueTask<bool> MoveNextAsync() => ValueTask.FromResult(items.MoveNext());

            public ValueTask DisposeAsync()
            {
                items.Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
