using System.Diagnostics.CodeAnalysis;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sql;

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
    /// How the engine runs the query, as text, a line for each step beneath the one that takes its rows: the joins in their order, and of each table the columns that are read and the filter its files are read by.
    /// Nothing is run: of a query that ends in one value (<c>Count</c>, <c>Sum</c>) the text is that of the rows before it. It is for people to read: the text is no format, and another version may write it otherwise.
    /// <code>
    /// Console.WriteLine(sales.Where(s => s.Day >= day).GroupBy(s => s.Shop).Select(g => new { g.Key, Total = g.Sum(s => s.Amount) }).Explain());
    /// </code>
    /// </summary>
    /// <param name="source">The query.</param>
    /// <exception cref="InvalidOperationException">The query is another provider's.</exception>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole.</exception>
    public static string Explain<T>(this IQueryable<T> source) => PlanRun.Explain(AsyncQueryExtensions.Of(source).Beneath());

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

    /// <summary>
    /// Reads the query's rows once, all of them, or a frame's, and says what their columns hold, a row for each: how many values and nulls, how many different values, the least, the
    /// greatest and the mean.
    /// </summary>
    /// <exception cref="InvalidOperationException">The query is another provider's.</exception>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole, or its elements are no rows (groups, chunks).</exception>
    public static DataFrame<ColumnSummary> Summarize<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(this IQueryable<T> source) => DualMode.Sync(SummarizeAsync(source, async: false, CancellationToken.None));

    /// <inheritdoc cref="Summarize{T}"/>
    public static async Task<DataFrame<ColumnSummary>> SummarizeAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(this IQueryable<T> source, CancellationToken cancellationToken = default) => await SummarizeAsync(source, async: true, cancellationToken).ConfigureAwait(false);

    private static ValueTask<DataFrame<ColumnSummary>> SummarizeAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IQueryable<T> source, bool async, CancellationToken cancellationToken)
    {
        Query<T> own = source as Query<T> ?? (source as DataFrame<T>)?.Query ?? new(AsyncQueryExtensions.ProviderOf(source), source.Expression);
        Query rows = Query.Of(ValueNames.Named<T>(own.AsTable(), Uuids.Of<T>));
        return Summary.OfAsync(rows, (source as DataFrame<T>)?.Schema ?? rows.Schema, async, cancellationToken);
    }

    /// <summary>
    /// How often each value comes, a null too: the most frequent first, those as frequent in the order they first come in. Of a query (<c>orders.Select(o => o.Region).ValueCounts()</c>), or a
    /// frame's column (<c>df.Column&lt;string&gt;("region").ValueCounts()</c>); rows of several columns are counted as wholes (<c>orders.Select(o => new { o.Region, o.Paid })</c>).
    /// </summary>
    /// <exception cref="InvalidOperationException">The query is another provider's.</exception>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole, or .NET does not compare its elements by what they hold (arrays, lists).</exception>
    public static DataFrame<ValueCount<T>> ValueCounts<T>(this IQueryable<T> source) => Counts(source).ToDataFrame();

    /// <inheritdoc cref="ValueCounts{T}"/>
    public static Task<DataFrame<ValueCount<T>>> ValueCountsAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) => Counts(source).ToDataFrameAsync(cancellationToken);

    // (LINQ's groups come in the order of their first rows, and its sort leaves those that tie as they are.)
    private static IQueryable<ValueCount<T>> Counts<T>(IQueryable<T> source) =>
        source.GroupBy(static value => value).Select(static group => new ValueCount<T>(group.Key, group.LongCount())).OrderByDescending(static counted => counted.Count);

    private static ValueTask<DataFrame<T>> CollectAsync<T>(IQueryable<T> source, bool async, CancellationToken cancellationToken) =>
        source is DataFrame<T> frame
            ? new(frame.Share())
            : (source as Query<T> ?? new Query<T>(AsyncQueryExtensions.ProviderOf(source), source.Expression)).CollectAsync(null, null, async, cancellationToken);
}
