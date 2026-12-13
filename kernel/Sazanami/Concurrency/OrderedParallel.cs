using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;

namespace Kaminari.Sazanami.Concurrency;

/// <summary>
/// Maps the items of a sequence on the thread pool, up to a window of them at once ahead of the consumer, and
/// delivers the results in the sequence's order. The window opens gradually (1, 2, 4, … items as results are taken),
/// so a consumer that stops after the first results has not paid for a full window. Every item taken from the source is handed to <c>map</c>, which
/// owns it from then on (disposes it when it must). A failing <c>map</c> fails the sequence at its item's place; a
/// failing source fails it after the results of the items taken before. Whenever the consumer stops (early, or on a
/// failure) the maps still running are waited for and their results dropped: given to <c>dropped</c> (which frees
/// what they hold), or left to the collector when there is none. Blocking (<see cref="Map"/>), the maps are items of a
/// <see cref="WorkGroup"/>: a helper of the pool runs one when free, else the consumer runs the one it needs next
/// (the pool's threads are help, never a dependency).
/// </summary>
internal static class OrderedParallel
{
    public static IEnumerable<TResult> Map<TSource, TResult>(IEnumerable<TSource> source, Func<TSource, TResult> map, int window, Action<TResult>? dropped = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(window);
        return Iterate(source, map, window, dropped);

        static IEnumerable<TResult> Iterate(IEnumerable<TSource> source, Func<TSource, TResult> map, int window, Action<TResult>? dropped)
        {
            var maps = new WorkGroup();
            Queue<Work<TResult>> running = new(window);
            ExceptionDispatchInfo? failed = null;
            using IEnumerator<TSource> items = source.GetEnumerator();
            bool more = true;
            int open = 1;
            try
            {
                while (true)
                {
                    while (more && running.Count < open)
                    {
                        more = Next(items, ref failed);
                        if (more)
                        {
                            TSource item = items.Current;
                            running.Enqueue(maps.Fork(() => map(item)));
                        }
                    }
                    if (running.Count == 0) break;
                    // In order: the next result made here when no helper has started it (none of those after it run
                    // meanwhile: they would hold the consumer past the moment its result is done).
                    yield return maps.Join(running.Dequeue(), help: false);
                    open = Math.Min(window, 2 * open);
                }
            }
            finally
            {
                // Every item taken is handed to its map (which owns it): those not started are run here, their results
                // dropped with those of the maps running.
                foreach (Work<TResult> work in running)
                {
                    maps.Wait(work, help: false);
                    if (dropped is not null && work.Failure is null) dropped(work.Result);
                }
            }
            failed?.Throw();
        }

        static bool Next(IEnumerator<TSource> items, ref ExceptionDispatchInfo? failed)
        {
            try
            {
                return items.MoveNext();
            }
            catch (Exception e)
            {
                failed = ExceptionDispatchInfo.Capture(e);
                return false;
            }
        }
    }

    /// <inheritdoc cref="OrderedParallel"/>
    public static IAsyncEnumerable<TResult> MapAsync<TSource, TResult>(IAsyncEnumerable<TSource> source, Func<TSource, TResult> map, int window,
        CancellationToken cancellationToken = default, Action<TResult>? dropped = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(window);
        return Iterate(source, map, window, dropped, cancellationToken);

        static async IAsyncEnumerable<TResult> Iterate(IAsyncEnumerable<TSource> source, Func<TSource, TResult> map, int window, Action<TResult>? dropped,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            Queue<Task<TResult>> running = new(window);
            ExceptionDispatchInfo? failed = null;
            IAsyncEnumerator<TSource> items = source.GetAsyncEnumerator(cancellationToken);
            await using var itemsDisposal = items.ConfigureAwait(false);
            bool more = true;
            int open = 1;
            try
            {
                while (true)
                {
                    while (more && running.Count < open)
                    {
                        (more, failed) = await Next(items).ConfigureAwait(false);
                        if (more)
                        {
                            TSource item = items.Current;
                            running.Enqueue(Task.Run(() => map(item)));
                        }
                    }
                    if (running.Count == 0) break;
                    yield return await running.Dequeue().ConfigureAwait(false);
                    open = Math.Min(window, 2 * open);
                }
            }
            finally
            {
                foreach (Task<TResult> task in running)
                {
                    await ((Task)task).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    if (dropped is not null && task.IsCompletedSuccessfully) dropped(task.Result);
                }
            }
            failed?.Throw();
        }

        static async ValueTask<(bool, ExceptionDispatchInfo?)> Next(IAsyncEnumerator<TSource> items)
        {
            try
            {
                return (await items.MoveNextAsync().ConfigureAwait(false), null);
            }
            catch (Exception e)
            {
                return (false, ExceptionDispatchInfo.Capture(e));
            }
        }
    }
}
