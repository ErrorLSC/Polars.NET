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
    public static Query<T> AsQuery<T>(this IEnumerable<T> rows) => rows.AsQuery(null);

    /// <summary>The same with the engine's options, and with batches of <paramref name="batchRows"/> rows made of the enumerable.</summary>
    internal static Query<T> AsQuery<T>(this IEnumerable<T> rows, EngineOptions? options, int batchRows = RowsSource.BatchRows)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return rows as Query<T> ?? new Query<T>(new QueryProvider(new RowsSource<T>(rows, batchRows), options), null);
    }
}
