using Kaminari.Inazuma;

namespace Kaminari.Linq;

/// <summary>Queries of the managed engine over rows in memory.</summary>
public static class QueryExtensions
{
    /// <summary>
    /// A query over <paramref name="rows"/>, whose steps (<c>Where</c>, <c>Select</c>, <c>GroupBy</c>, <c>Join</c>, ...)
    /// the managed engine runs when the query's rows are asked for. A record, class or struct gives one column for each of
    /// its public readable properties; any other type one column named <c>value</c>.
    /// <para>
    /// The rows are not enumerated here, and not held: each run of a query enumerates them once for each time the query
    /// reads them (a query that joins them with themselves enumerates twice, perhaps at the same time), on threads of the
    /// engine's, and what the enumeration throws is the run's failure.
    /// </para>
    /// </summary>
    /// <exception cref="NotSupportedException">The type of the rows has no columns (one that contains itself).</exception>
    public static Query<T> AsQuery<T>(this IEnumerable<T> rows) => rows.AsQuery((EngineOptions?)null);

    /// <summary>
    /// The same over rows that come in an order, said as the query that would sort them so: <c>readings.AsQuery(rows => rows.OrderBy(r => r.Time))</c>. A query then need not sort
    /// them by it, joins by it and groups by it as the rows come. It is believed without a look: where the rows do not come so, results are wrong.
    /// </summary>
    /// <exception cref="ArgumentException">What is said is more than an order by members of the rows, or the rows are a query's.</exception>
    /// <exception cref="NotSupportedException">The type of the rows has no columns (one that contains itself).</exception>
    public static Query<T> AsQuery<T>(this IEnumerable<T> rows, Func<IQueryable<T>, IOrderedQueryable<T>> sortedBy)
    {
        ArgumentNullException.ThrowIfNull(rows);
        ArgumentNullException.ThrowIfNull(sortedBy);
        if (rows is Query<T>) throw new ArgumentException("The rows are a query's, which gives them in the order its steps make: sort them with OrderBy.", nameof(rows));
        return new(new QueryProvider(StoredOrder.Of(new RowsSource<T>(rows), sortedBy), null), null);
    }

    /// <summary>The same with the engine's options, and with batches of <paramref name="batchRows"/> rows made of the enumerable.</summary>
    internal static Query<T> AsQuery<T>(this IEnumerable<T> rows, EngineOptions? options, int batchRows = RowsSource.BatchRows)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return rows as Query<T> ?? new Query<T>(new QueryProvider(new RowsSource<T>(rows, batchRows), options), null);
    }
}
