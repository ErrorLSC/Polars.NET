using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Linq;

/// <summary>A query's rows kept in memory, and shown.</summary>
public static class FrameExtensions
{
    /// <summary>Runs the query: its rows in memory, column by column, for the caller to keep and to query again; no object is made of one. A frame's own rows are shared.</summary>
    /// <exception cref="InvalidOperationException">A member that holds no null would get one, or the query is another provider's.</exception>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole, or its elements are no rows (groups, chunks).</exception>
    public static DataFrame<T> ToDataFrame<T>(this IQueryable<T> source) => DualMode.Sync(CollectAsync(source, async: false, CancellationToken.None));

    /// <inheritdoc cref="ToDataFrame{T}"/>
    public static async Task<DataFrame<T>> ToDataFrameAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) => await CollectAsync(source, async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Runs the query for its first rows, and writes them to the console as a table, below their columns' names and types: no more is read than they need. Where it is wider than the
    /// console, long values are cut and columns in the middle left out. Of a frame the last rows are shown too (<see cref="DataFrame{T}.Show"/>).
    /// </summary>
    /// <param name="source">The query.</param>
    /// <param name="rows">How many rows to show at most.</param>
    /// <exception cref="InvalidOperationException">A member that holds no null would get one, or the query is another provider's.</exception>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole, or its elements are no rows (groups, chunks).</exception>
    public static void Show<T>(this IQueryable<T> source, int rows = FrameText.Rows)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(rows);
        if (source is DataFrame<T> frame)
        {
            frame.Show(rows);
            return;
        }
        // (One more tells whether there are more.)
        using DataFrame<T> first = source.Take(rows == int.MaxValue ? rows : rows + 1).ToDataFrame();
        Console.WriteLine(first.FirstAsText(rows));
    }

    private static ValueTask<DataFrame<T>> CollectAsync<T>(IQueryable<T> source, bool async, CancellationToken cancellationToken) =>
        source is DataFrame<T> frame
            ? new(frame.Share())
            : (source as Query<T> ?? new Query<T>(AsyncQueryExtensions.ProviderOf(source), source.Expression)).CollectAsync(null, null, async, cancellationToken);
}
