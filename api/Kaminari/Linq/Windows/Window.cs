namespace Kaminari.Linq.Windows;

/// <summary>
/// The rows a value is worked out over, and the functions of a row's place among them. A window is a value within a query: written where it is used, or named by a <c>let</c> and used by several columns.
/// <code>
/// from e in sales
/// let w = Window.PartitionBy(e.Shop).OrderBy(e.Day)
/// select new { e.Shop, e.Day, Number = Window.RowNumber().Over(w), SoFar = e.Amount.Sum().Over(w), Week = e.Amount.Average().Over(w.Rows(-6, 0)) }
/// </code>
/// Of a window with an order an aggregate reads the rows from the partition's first up to the row and those tied with it, as SQL's do, unless <see cref="OrderedWindow.Rows"/> or its like say others;
/// of one without an order the whole partition. Tied rows count together there, while <see cref="OrderedWindow.Rows"/> counts them one by one: a last <c>ThenBy(e.Id)</c> says which comes first.
/// <para>What a window gives is a value as any other: it stands in a <c>where</c> (<c>where Window.RowNumber().Over(w) &lt;= 3</c>), an <c>orderby</c>, and in another function (<c>(e.Seller != e.Seller.Lag() ? 1 : 0).Sum().Over(w)</c> numbers the runs of a seller).</para>
/// </summary>
/// <remarks>All of it stands in a query alone, which the compiler reads: called anywhere else, it throws.</remarks>
public static class Window
{
    /// <summary>The rows whose <paramref name="key"/> equals the row's: <c>Window.PartitionBy(e.Shop)</c>, several as <c>Window.PartitionBy(new { e.Shop, e.Year })</c>.</summary>
    public static PartitionedWindow PartitionBy<TKey>(TKey key) => throw InQueries();

    /// <summary>All rows, the least <paramref name="key"/> first.</summary>
    public static OrderedWindow OrderBy<TKey>(TKey key) => throw InQueries();

    /// <summary>All rows, the greatest <paramref name="key"/> first.</summary>
    public static OrderedWindow OrderByDescending<TKey>(TKey key) => throw InQueries();

    /// <summary>The row's number in its partition, from 1. Of rows the order leaves tied, and of a window without an order, in the order of the query's rows.</summary>
    public static long RowNumber() => throw InQueries();

    /// <summary>The row's rank, from 1: one more than the rows before it. Tied rows have the same, and the next one's leaves a gap (1, 2, 2, 4).</summary>
    public static long Rank() => throw InQueries();

    /// <summary>The row's rank without gaps behind tied rows (1, 2, 2, 3).</summary>
    public static long DenseRank() => throw InQueries();

    /// <summary>The share of the partition's other rows that come before the row: 0 for the first, 1 for a last one that is not tied.</summary>
    public static double PercentRank() => throw InQueries();

    /// <summary>The share of the partition's rows up to the row and those tied with it: above 0, and 1 for the last.</summary>
    public static double CumeDist() => throw InQueries();

    /// <summary>The number, from 1, of the row's part where the partition is cut into <paramref name="parts"/> of as many rows each as can be, the larger ones first.</summary>
    public static long NTile(int parts) => throw InQueries();

    /// <summary>How many rows there are.</summary>
    public static long Count() => throw InQueries();

    /// <summary>How many rows have a <paramref name="value"/> that is not null.</summary>
    public static long Count<T>(T value) => throw InQueries();

    internal static InvalidOperationException InQueries([System.Runtime.CompilerServices.CallerMemberName] string name = "") =>
        new($"{name} of {typeof(Window).Namespace} says what a query is to compute, and stands within one alone: query.Select(e => new {{ e.Id, Total = e.Amount.Sum().Over(e.Shop) }}).");
}

/// <summary>The rows of a partition: <see cref="Window.PartitionBy"/>, or an <see cref="OrderedWindow"/> once its rows are chosen.</summary>
public class PartitionedWindow
{
    private protected PartitionedWindow() { }

    /// <summary>The partition's rows, the least <paramref name="key"/> first (a null before all others).</summary>
    public OrderedWindow OrderBy<TKey>(TKey key) => throw Window.InQueries();

    /// <summary>The partition's rows, the greatest <paramref name="key"/> first (a null after all others).</summary>
    public OrderedWindow OrderByDescending<TKey>(TKey key) => throw Window.InQueries();
}

/// <summary>
/// The rows of a partition in an order. Which of them an aggregate reads for a row, <see cref="Rows"/>, <see cref="Groups"/> and <see cref="Range(long?, long?)"/> say, by distances from the row along
/// that order: a negative one lies before it, 0 is the row itself, a positive one behind it, and <c>null</c> is the partition's end on that side. They mean nothing to the functions of a row's
/// place (<see cref="Window.RowNumber"/>, <see cref="Window.Rank"/>, <c>Lag</c>, ...), which read the whole partition.
/// </summary>
public sealed class OrderedWindow : PartitionedWindow
{
    internal OrderedWindow() { }

    /// <summary>Of rows tied so far, the least <paramref name="key"/> first.</summary>
    public OrderedWindow ThenBy<TKey>(TKey key) => throw Window.InQueries();

    /// <summary>Of rows tied so far, the greatest <paramref name="key"/> first.</summary>
    public OrderedWindow ThenByDescending<TKey>(TKey key) => throw Window.InQueries();

    /// <summary>So many rows before the row to so many behind it: <c>Rows(-6, 0)</c> the row and the six before it, <c>Rows(null, null)</c> the whole partition.</summary>
    public OrderedWindow Rows(long? from, long? to) => throw Window.InQueries();

    /// <summary>As <see cref="Rows"/>, counted in groups of tied rows: <c>Groups(-1, 0)</c> the rows tied with the row and those of the value before.</summary>
    public OrderedWindow Groups(long? from, long? to) => throw Window.InQueries();

    /// <summary>The rows whose key, a whole number or a decimal and the only one of the order, lies no further from the row's than this: <c>Range(-10, 0)</c>.</summary>
    public OrderedWindow Range(long? from, long? to) => throw Window.InQueries();

    /// <summary>The rows whose key, a <c>DateOnly</c>, <c>DateTime</c> or <c>DateTimeOffset</c> and the only one of the order, lies no further from the row's than this: <c>Range(TimeSpan.FromDays(-6), TimeSpan.Zero)</c> is the last seven days.</summary>
    public OrderedWindow Range(TimeSpan? from, TimeSpan? to) => throw Window.InQueries();
}
