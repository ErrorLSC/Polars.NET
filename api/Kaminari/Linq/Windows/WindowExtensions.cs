using System.Numerics;

namespace Kaminari.Linq.Windows;

/// <summary>
/// Functions of a value over other rows than its own, and <see cref="Over{T, TKey}(T, TKey)"/>, which says over which: <c>e.Salary.Average().Over(e.Department)</c>. It is the last of an expression, which may hold
/// several of them and values of the row as well: <c>(e.Salary - e.Salary.Average()).Over(e.Department)</c>. Without it they read all rows, in the order the query has them.
/// </summary>
/// <remarks>All of it stands in a query alone, which the compiler reads: called anywhere else, it throws. Nulls are passed over by every aggregate.</remarks>
public static class WindowExtensions
{
    /// <summary>The functions in <paramref name="value"/> over the rows whose <paramref name="key"/> equals the row's; several keys as <c>.Over(new { e.Shop, e.Year })</c>.</summary>
    public static T Over<T, TKey>(this T value, TKey key) => throw Window.InQueries();

    /// <summary>The functions in <paramref name="value"/> over the rows of <paramref name="window"/>.</summary>
    public static T Over<T>(this T value, PartitionedWindow window) => throw Window.InQueries();

    /// <summary>The sum; 0 of no values. One too large for its type fails the query.</summary>
    public static T Sum<T>(this T value) where T : struct, INumber<T> => throw Window.InQueries();

    /// <inheritdoc cref="Sum{T}(T)"/>
    public static T? Sum<T>(this T? value) where T : struct, INumber<T> => throw Window.InQueries();

    /// <summary>The average.</summary>
    public static double Average(this int value) => throw Window.InQueries();

    /// <inheritdoc cref="Average(int)"/>
    public static double? Average(this int? value) => throw Window.InQueries();

    /// <inheritdoc cref="Average(int)"/>
    public static double Average(this long value) => throw Window.InQueries();

    /// <inheritdoc cref="Average(int)"/>
    public static double? Average(this long? value) => throw Window.InQueries();

    /// <inheritdoc cref="Average(int)"/>
    public static double Average(this double value) => throw Window.InQueries();

    /// <inheritdoc cref="Average(int)"/>
    public static double? Average(this double? value) => throw Window.InQueries();

    /// <inheritdoc cref="Average(int)"/>
    public static float Average(this float value) => throw Window.InQueries();

    /// <inheritdoc cref="Average(int)"/>
    public static float? Average(this float? value) => throw Window.InQueries();

    /// <inheritdoc cref="Average(int)"/>
    public static decimal Average(this decimal value) => throw Window.InQueries();

    /// <inheritdoc cref="Average(int)"/>
    public static decimal? Average(this decimal? value) => throw Window.InQueries();

    /// <summary>The least value.</summary>
    public static T Min<T>(this T value) where T : struct => throw Window.InQueries();

    /// <inheritdoc cref="Min{T}(T)"/>
    public static T? Min<T>(this T? value) where T : struct => throw Window.InQueries();

    /// <inheritdoc cref="Min{T}(T)"/>
    public static string? Min(this string? value) => throw Window.InQueries();

    /// <summary>The greatest value.</summary>
    public static T Max<T>(this T value) where T : struct => throw Window.InQueries();

    /// <inheritdoc cref="Max{T}(T)"/>
    public static T? Max<T>(this T? value) where T : struct => throw Window.InQueries();

    /// <inheritdoc cref="Max{T}(T)"/>
    public static string? Max(this string? value) => throw Window.InQueries();

    /// <summary>The value in the middle, or the mean of the two there.</summary>
    public static double? Median<T>(this T value) where T : struct, INumber<T> => throw Window.InQueries();

    /// <inheritdoc cref="Median{T}(T)"/>
    public static double? Median<T>(this T? value) where T : struct, INumber<T> => throw Window.InQueries();

    /// <summary>The standard deviation of a sample; null of fewer than two values.</summary>
    public static double? StdDev<T>(this T value) where T : struct, INumber<T> => throw Window.InQueries();

    /// <inheritdoc cref="StdDev{T}(T)"/>
    public static double? StdDev<T>(this T? value) where T : struct, INumber<T> => throw Window.InQueries();

    /// <summary>The variance of a sample; null of fewer than two values.</summary>
    public static double? Variance<T>(this T value) where T : struct, INumber<T> => throw Window.InQueries();

    /// <inheritdoc cref="Variance{T}(T)"/>
    public static double? Variance<T>(this T? value) where T : struct, INumber<T> => throw Window.InQueries();

    /// <summary>The value of the first of the rows, also where that is null.</summary>
    public static T FirstValue<T>(this T value) => throw Window.InQueries();

    /// <summary>The value of the last of the rows, also where that is null. Of a window with an order those end with the row itself and the ones tied with it: <c>Rows(null, null)</c> reads on to the partition's last.</summary>
    public static T LastValue<T>(this T value) => throw Window.InQueries();

    /// <summary>The value <paramref name="rows"/> rows before the row; null where there is none.</summary>
    public static T? Lag<T>(this T value, int rows = 1) where T : struct => throw Window.InQueries();

    /// <inheritdoc cref="Lag{T}(T, int)"/>
    public static T? Lag<T>(this T? value, int rows = 1) where T : struct => throw Window.InQueries();

    /// <summary>The value <paramref name="rows"/> rows before the row; <paramref name="otherwise"/>, which may be a value of the row (<c>e.Amount.Lag(1, e.Amount)</c>), where there is no such row.</summary>
    public static T Lag<T>(this T value, int rows, T otherwise) => throw Window.InQueries();

    /// <summary>The value <paramref name="rows"/> rows behind the row; null where there is none.</summary>
    public static T? Lead<T>(this T value, int rows = 1) where T : struct => throw Window.InQueries();

    /// <inheritdoc cref="Lead{T}(T, int)"/>
    public static T? Lead<T>(this T? value, int rows = 1) where T : struct => throw Window.InQueries();

    /// <summary>The value <paramref name="rows"/> rows behind the row; <paramref name="otherwise"/>, which may be a value of the row (<c>e.Amount.Lead(1, e.Amount)</c>), where there is no such row.</summary>
    public static T Lead<T>(this T value, int rows, T otherwise) => throw Window.InQueries();
}

/// <summary>The functions of <see cref="WindowExtensions"/> whose values are texts, lists or other objects.</summary>
public static class WindowReferenceExtensions
{
    /// <summary>The value <paramref name="rows"/> rows before the row; null where there is none.</summary>
    public static T? Lag<T>(this T? value, int rows = 1) where T : class => throw Window.InQueries();

    /// <summary>The value <paramref name="rows"/> rows behind the row; null where there is none.</summary>
    public static T? Lead<T>(this T? value, int rows = 1) where T : class => throw Window.InQueries();
}
