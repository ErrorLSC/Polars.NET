using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Linq;

/// <summary>A query's rows kept in memory.</summary>
public static class FrameExtensions
{
    /// <summary>Runs the query: its rows in memory, column by column, for the caller to keep and to query again; no object is made of one. A frame's own rows are shared.</summary>
    /// <exception cref="InvalidOperationException">A member that holds no null would get one, or the query is another provider's.</exception>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole, or its elements are no rows (groups, chunks).</exception>
    public static DataFrame<T> ToDataFrame<T>(this IQueryable<T> source) => DualMode.Sync(CollectAsync(source, async: false, CancellationToken.None));

    /// <inheritdoc cref="ToDataFrame{T}"/>
    public static async Task<DataFrame<T>> ToDataFrameAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) => await CollectAsync(source, async: true, cancellationToken).ConfigureAwait(false);

    private static ValueTask<DataFrame<T>> CollectAsync<T>(IQueryable<T> source, bool async, CancellationToken cancellationToken) =>
        source is DataFrame<T> frame
            ? new(frame.Share())
            : (source as Query<T> ?? new Query<T>(AsyncQueryExtensions.ProviderOf(source), source.Expression)).CollectAsync(null, null, async, cancellationToken);
}
