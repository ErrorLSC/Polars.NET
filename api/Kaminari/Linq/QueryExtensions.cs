using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using Kaminari.Inazuma;

namespace Kaminari.Linq;

/// <summary>Queries of the managed engine over rows in memory.</summary>
public static class QueryExtensions
{
    /// <summary>
    /// A query over <paramref name="rows"/>, whose steps (<c>Where</c>, <c>Select</c>, <c>GroupBy</c>, <c>Join</c>, ...)
    /// the managed engine runs when the query's rows are asked for: <see cref="Query.ScanRows{T}"/>, which says how the rows are read, as an extension.
    /// </summary>
    /// <exception cref="NotSupportedException">The type of the rows has no columns (one that contains itself).</exception>
    public static Query<T> AsQuery<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(this IEnumerable<T> rows) => Query.ScanRows(rows);

    /// <summary>
    /// The same over rows that come in an order, said as the query that would sort them so: <c>readings.AsQuery(rows => rows.OrderBy(r => r.Time))</c>. A query then need not sort
    /// them by it, joins by it and groups by it as the rows come. It is believed without a look: where the rows do not come so, results are wrong.
    /// </summary>
    /// <exception cref="ArgumentException">What is said is more than an order by members of the rows, or the rows are a query's.</exception>
    /// <exception cref="NotSupportedException">The type of the rows has no columns (one that contains itself).</exception>
    public static Query<T> AsQuery<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(this IEnumerable<T> rows, Func<IQueryable<T>, IOrderedQueryable<T>> sortedBy)
    {
        ArgumentNullException.ThrowIfNull(sortedBy);
        return Query.ScanRows(rows, sortedBy);
    }

    /// <summary>Not to be called: files are read by <see cref="Query.ScanParquet(string, Kaminari.Seseragi.Files.Parquet.ParquetDatasetOptions, string)"/> and its like.</summary>
    [Obsolete(Query.TextIsNoRows, error: true), EditorBrowsable(EditorBrowsableState.Never)]
    public static Query AsQuery(this string path) => throw new NotSupportedException(Query.TextIsNoRows);

    /// <summary>The same with the engine's options, and with batches of <paramref name="batchRows"/> rows made of the enumerable.</summary>
    internal static Query<T> AsQuery<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(this IEnumerable<T> rows, EngineOptions? options, int batchRows = RowsSource.BatchRows)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return rows as Query<T> ?? (rows as DataFrame<T>)?.Query ?? new Query<T>(new QueryProvider(new RowsSource<T>(rows, batchRows), options), null);
    }
}
