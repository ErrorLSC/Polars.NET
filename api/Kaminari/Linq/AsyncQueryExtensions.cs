using System.Linq.Expressions;
using System.Reflection;

namespace Kaminari.Linq;

/// <summary>
/// The values and the rows of a query of the managed engine (<see cref="QueryExtensions.AsQuery{T}(IEnumerable{T})"/>), awaited: each what
/// LINQ's own method of the name without <c>Async</c> gives, refuses and throws. The thread is given back where the engine waits for a
/// source to be read; what it computes it computes on the thread that asked, with the help of the pool's.
/// </summary>
public static class AsyncQueryExtensions
{
    /// <summary>The rows of the query in a list.</summary>
    public static async Task<List<T>> ToListAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        await Of(source).ListAsync<T>(async: true, cancellationToken).ConfigureAwait(false);

    /// <summary>The rows of the query in an array.</summary>
    public static async Task<T[]> ToArrayAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        [.. await Of(source).ListAsync<T>(async: true, cancellationToken).ConfigureAwait(false)];

    /// <summary>
    /// The rows of the query for <c>await foreach</c>, read as they are asked for; left early, the run ends there. (A query is no
    /// <see cref="IAsyncEnumerable{T}"/> itself: its steps would then be .NET's, over the rows in memory, as much as the engine's.)
    /// </summary>
    public static IAsyncEnumerable<T> AsAsyncEnumerable<T>(this IQueryable<T> source) => Of(source).ElementsAsync<T>(CancellationToken.None);

    /// <summary>The different rows of the query in a set.</summary>
    public static Task<HashSet<T>> ToHashSetAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        source.ToHashSetAsync(null, cancellationToken);

    /// <summary>The same, by <paramref name="comparer"/> (null: the default one).</summary>
    public static async Task<HashSet<T>> ToHashSetAsync<T>(this IQueryable<T> source, IEqualityComparer<T>? comparer, CancellationToken cancellationToken = default) =>
        await source.AsAsyncEnumerable().ToHashSetAsync(comparer, cancellationToken).ConfigureAwait(false);

    /// <summary>The rows of the query by a key, made of each row as it is read; fails if two have the same.</summary>
    public static Task<Dictionary<TKey, T>> ToDictionaryAsync<T, TKey>(this IQueryable<T> source, Func<T, TKey> keySelector, CancellationToken cancellationToken = default) where TKey : notnull =>
        source.ToDictionaryAsync(keySelector, null, cancellationToken);

    /// <summary>The same, by <paramref name="comparer"/> (null: the default one).</summary>
    public static async Task<Dictionary<TKey, T>> ToDictionaryAsync<T, TKey>(this IQueryable<T> source, Func<T, TKey> keySelector, IEqualityComparer<TKey>? comparer, CancellationToken cancellationToken = default) where TKey : notnull =>
        await source.AsAsyncEnumerable().ToDictionaryAsync(keySelector, comparer, cancellationToken).ConfigureAwait(false);

    /// <summary>What <paramref name="elementSelector"/> makes of the rows of the query by a key, both made of each row as it is read; fails if two have the same.</summary>
    public static Task<Dictionary<TKey, TElement>> ToDictionaryAsync<T, TKey, TElement>(this IQueryable<T> source, Func<T, TKey> keySelector, Func<T, TElement> elementSelector, CancellationToken cancellationToken = default) where TKey : notnull =>
        source.ToDictionaryAsync(keySelector, elementSelector, null, cancellationToken);

    /// <summary>The same, by <paramref name="comparer"/> (null: the default one).</summary>
    public static async Task<Dictionary<TKey, TElement>> ToDictionaryAsync<T, TKey, TElement>(this IQueryable<T> source, Func<T, TKey> keySelector, Func<T, TElement> elementSelector, IEqualityComparer<TKey>? comparer, CancellationToken cancellationToken = default) where TKey : notnull =>
        await source.AsAsyncEnumerable().ToDictionaryAsync(keySelector, elementSelector, comparer, cancellationToken).ConfigureAwait(false);

    /// <summary>The pairs of the query in a dictionary; fails if two have the same key.</summary>
    public static Task<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(this IQueryable<KeyValuePair<TKey, TValue>> source, CancellationToken cancellationToken = default) where TKey : notnull =>
        source.ToDictionaryAsync(null, cancellationToken);

    /// <summary>The same, by <paramref name="comparer"/> (null: the default one).</summary>
    public static async Task<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(this IQueryable<KeyValuePair<TKey, TValue>> source, IEqualityComparer<TKey>? comparer, CancellationToken cancellationToken = default) where TKey : notnull =>
        await source.AsAsyncEnumerable().ToDictionaryAsync(comparer, cancellationToken).ConfigureAwait(false);

    /// <summary>The pairs of the query in a dictionary; fails if two have the same key.</summary>
    public static Task<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(this IQueryable<(TKey Key, TValue Value)> source, CancellationToken cancellationToken = default) where TKey : notnull =>
        source.ToDictionaryAsync(null, cancellationToken);

    /// <summary>The same, by <paramref name="comparer"/> (null: the default one).</summary>
    public static async Task<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(this IQueryable<(TKey Key, TValue Value)> source, IEqualityComparer<TKey>? comparer, CancellationToken cancellationToken = default) where TKey : notnull =>
        await source.AsAsyncEnumerable().ToDictionaryAsync(comparer, cancellationToken).ConfigureAwait(false);

    /// <summary>The rows of the query in groups by a key, made of each row in memory.</summary>
    public static Task<ILookup<TKey, T>> ToLookupAsync<T, TKey>(this IQueryable<T> source, Func<T, TKey> keySelector, CancellationToken cancellationToken = default) =>
        source.ToLookupAsync(keySelector, null, cancellationToken);

    /// <summary>The same, by <paramref name="comparer"/> (null: the default one).</summary>
    public static async Task<ILookup<TKey, T>> ToLookupAsync<T, TKey>(this IQueryable<T> source, Func<T, TKey> keySelector, IEqualityComparer<TKey>? comparer, CancellationToken cancellationToken = default) =>
        await source.AsAsyncEnumerable().ToLookupAsync(keySelector, comparer, cancellationToken).ConfigureAwait(false);

    /// <summary>What <paramref name="elementSelector"/> makes of the rows of the query in groups by a key, both made of each row in memory.</summary>
    public static Task<ILookup<TKey, TElement>> ToLookupAsync<T, TKey, TElement>(this IQueryable<T> source, Func<T, TKey> keySelector, Func<T, TElement> elementSelector, CancellationToken cancellationToken = default) =>
        source.ToLookupAsync(keySelector, elementSelector, null, cancellationToken);

    /// <summary>The same, by <paramref name="comparer"/> (null: the default one).</summary>
    public static async Task<ILookup<TKey, TElement>> ToLookupAsync<T, TKey, TElement>(this IQueryable<T> source, Func<T, TKey> keySelector, Func<T, TElement> elementSelector, IEqualityComparer<TKey>? comparer, CancellationToken cancellationToken = default) =>
        await source.AsAsyncEnumerable().ToLookupAsync(keySelector, elementSelector, comparer, cancellationToken).ConfigureAwait(false);

    /// <summary>Whether the query has a row: no more is read than up to the first.</summary>
    public static Task<bool> AnyAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Any, cancellationToken);

    /// <summary>Whether a row of the query is as <paramref name="predicate"/> says: no more is read than up to the first.</summary>
    public static Task<bool> AnyAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Any, predicate, cancellationToken);

    /// <summary>Whether every row of the query is as <paramref name="predicate"/> says: no more is read than up to the first that is not.</summary>
    public static Task<bool> AllAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.All, predicate, cancellationToken);

    /// <summary>How many rows the query has.</summary>
    public static Task<int> CountAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Count, cancellationToken);

    /// <summary>How many rows of the query are as <paramref name="predicate"/> says.</summary>
    public static Task<int> CountAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Count, predicate, cancellationToken);

    /// <summary>How many rows the query has.</summary>
    public static Task<long> LongCountAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.LongCount, cancellationToken);

    /// <summary>How many rows of the query are as <paramref name="predicate"/> says.</summary>
    public static Task<long> LongCountAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.LongCount, predicate, cancellationToken);

    /// <summary>The first row of the query; fails if there is none.</summary>
    public static Task<T> FirstAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.First, cancellationToken);

    /// <summary>The first row of the query that is as <paramref name="predicate"/> says; fails if there is none.</summary>
    public static Task<T> FirstAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.First, predicate, cancellationToken);

    /// <summary>The first row of the query, or the default of its type where there is none.</summary>
    public static Task<T?> FirstOrDefaultAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.FirstOrDefault, cancellationToken);

    /// <summary>The first row of the query, or <paramref name="defaultValue"/> where there is none.</summary>
    public static Task<T> FirstOrDefaultAsync<T>(this IQueryable<T> source, T defaultValue, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.FirstOrDefault, defaultValue, cancellationToken);

    /// <summary>The first row of the query that is as <paramref name="predicate"/> says, or the default of its type where there is none.</summary>
    public static Task<T?> FirstOrDefaultAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.FirstOrDefault, predicate, cancellationToken);

    /// <summary>The first row of the query that is as <paramref name="predicate"/> says, or <paramref name="defaultValue"/> where there is none.</summary>
    public static Task<T> FirstOrDefaultAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, T defaultValue, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.FirstOrDefault, predicate, defaultValue, cancellationToken);

    /// <summary>The last row of the query; fails if there is none.</summary>
    public static Task<T> LastAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Last, cancellationToken);

    /// <summary>The last row of the query that is as <paramref name="predicate"/> says; fails if there is none.</summary>
    public static Task<T> LastAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Last, predicate, cancellationToken);

    /// <summary>The last row of the query, or the default of its type where there is none.</summary>
    public static Task<T?> LastOrDefaultAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.LastOrDefault, cancellationToken);

    /// <summary>The last row of the query, or <paramref name="defaultValue"/> where there is none.</summary>
    public static Task<T> LastOrDefaultAsync<T>(this IQueryable<T> source, T defaultValue, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.LastOrDefault, defaultValue, cancellationToken);

    /// <summary>The last row of the query that is as <paramref name="predicate"/> says, or the default of its type where there is none.</summary>
    public static Task<T?> LastOrDefaultAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.LastOrDefault, predicate, cancellationToken);

    /// <summary>The last row of the query that is as <paramref name="predicate"/> says, or <paramref name="defaultValue"/> where there is none.</summary>
    public static Task<T> LastOrDefaultAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, T defaultValue, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.LastOrDefault, predicate, defaultValue, cancellationToken);

    /// <summary>The one row of the query; fails if there is none or if there are more.</summary>
    public static Task<T> SingleAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Single, cancellationToken);

    /// <summary>The one row of the query that is as <paramref name="predicate"/> says; fails if there is none or if there are more.</summary>
    public static Task<T> SingleAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Single, predicate, cancellationToken);

    /// <summary>The one row of the query, or the default of its type where there is none; fails if there are more.</summary>
    public static Task<T?> SingleOrDefaultAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.SingleOrDefault, cancellationToken);

    /// <summary>The one row of the query, or <paramref name="defaultValue"/> where there is none; fails if there are more.</summary>
    public static Task<T> SingleOrDefaultAsync<T>(this IQueryable<T> source, T defaultValue, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.SingleOrDefault, defaultValue, cancellationToken);

    /// <summary>The one row of the query that is as <paramref name="predicate"/> says, or the default of its type where there is none; fails if there are more.</summary>
    public static Task<T?> SingleOrDefaultAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.SingleOrDefault, predicate, cancellationToken);

    /// <summary>The one row of the query that is as <paramref name="predicate"/> says, or <paramref name="defaultValue"/> where there is none; fails if there are more.</summary>
    public static Task<T> SingleOrDefaultAsync<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, T defaultValue, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.SingleOrDefault, predicate, defaultValue, cancellationToken);

    /// <summary>The row at <paramref name="index"/>; fails if there is none.</summary>
    public static Task<T> ElementAtAsync<T>(this IQueryable<T> source, int index, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.ElementAt, index, cancellationToken);

    /// <summary>The row at <paramref name="index"/>, or the default of its type where there is none.</summary>
    public static Task<T?> ElementAtOrDefaultAsync<T>(this IQueryable<T> source, int index, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.ElementAtOrDefault, index, cancellationToken);

    /// <summary>The row at <paramref name="index"/>; fails if there is none.</summary>
    public static Task<T> ElementAtAsync<T>(this IQueryable<T> source, Index index, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.ElementAt, index, cancellationToken);

    /// <summary>The row at <paramref name="index"/>, or the default of its type where there is none.</summary>
    public static Task<T?> ElementAtOrDefaultAsync<T>(this IQueryable<T> source, Index index, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.ElementAtOrDefault, index, cancellationToken);

    /// <summary>Whether <paramref name="item"/> is among the rows: no more is read than up to it.</summary>
    public static Task<bool> ContainsAsync<T>(this IQueryable<T> source, T item, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Contains, item, cancellationToken);

    /// <summary>The least of the values.</summary>
    public static Task<T?> MinAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Min, cancellationToken);

    /// <summary>The least value <paramref name="selector"/> gives of a row.</summary>
    public static Task<TResult?> MinAsync<T, TResult>(this IQueryable<T> source, Expression<Func<T, TResult>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Min, selector, cancellationToken);

    /// <summary>The first row with the least key.</summary>
    public static Task<T?> MinByAsync<T, TKey>(this IQueryable<T> source, Expression<Func<T, TKey>> keySelector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.MinBy, keySelector, cancellationToken);

    /// <summary>The greatest of the values.</summary>
    public static Task<T?> MaxAsync<T>(this IQueryable<T> source, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Max, cancellationToken);

    /// <summary>The greatest value <paramref name="selector"/> gives of a row.</summary>
    public static Task<TResult?> MaxAsync<T, TResult>(this IQueryable<T> source, Expression<Func<T, TResult>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Max, selector, cancellationToken);

    /// <summary>The first row with the greatest key.</summary>
    public static Task<T?> MaxByAsync<T, TKey>(this IQueryable<T> source, Expression<Func<T, TKey>> keySelector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.MaxBy, keySelector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<int> SumAsync(this IQueryable<int> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<int> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, int>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<int?> SumAsync(this IQueryable<int?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<int?> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, int?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<long> SumAsync(this IQueryable<long> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<long> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, long>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<long?> SumAsync(this IQueryable<long?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<long?> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, long?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<float> SumAsync(this IQueryable<float> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<float> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, float>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<float?> SumAsync(this IQueryable<float?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<float?> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, float?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<double> SumAsync(this IQueryable<double> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<double> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, double>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<double?> SumAsync(this IQueryable<double?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<double?> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, double?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<decimal> SumAsync(this IQueryable<decimal> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<decimal> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, decimal>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The sum of the values.</summary>
    public static Task<decimal?> SumAsync(this IQueryable<decimal?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Sum, cancellationToken);

    /// <summary>The sum of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<decimal?> SumAsync<T>(this IQueryable<T> source, Expression<Func<T, decimal?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Sum, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<double> AverageAsync(this IQueryable<int> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<double> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, int>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<double?> AverageAsync(this IQueryable<int?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<double?> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, int?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<double> AverageAsync(this IQueryable<long> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<double> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, long>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<double?> AverageAsync(this IQueryable<long?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<double?> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, long?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<float> AverageAsync(this IQueryable<float> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<float> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, float>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<float?> AverageAsync(this IQueryable<float?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<float?> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, float?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<double> AverageAsync(this IQueryable<double> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<double> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, double>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<double?> AverageAsync(this IQueryable<double?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<double?> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, double?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<decimal> AverageAsync(this IQueryable<decimal> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<decimal> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, decimal>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>The average of the values.</summary>
    public static Task<decimal?> AverageAsync(this IQueryable<decimal?> source, CancellationToken cancellationToken = default) => Run(source, Queryable.Average, cancellationToken);

    /// <summary>The average of what <paramref name="selector"/> gives of each row.</summary>
    public static Task<decimal?> AverageAsync<T>(this IQueryable<T> source, Expression<Func<T, decimal?>> selector, CancellationToken cancellationToken = default) =>
        Run(source, Queryable.Average, selector, cancellationToken);

    /// <summary>Whether the query gives the rows of <paramref name="second"/>, as many and in the same order: read side by side, up to the first that differ.</summary>
    public static Task<bool> SequenceEqualAsync<T>(this IQueryable<T> source, IEnumerable<T> second, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(second);
        return Run<T, bool>(source, new Func<IQueryable<T>, IEnumerable<T>, bool>(Queryable.SequenceEqual).Method, [second is IQueryable<T> query ? query.Expression : Expression.Constant(second, typeof(IEnumerable<T>))], cancellationToken);
    }

    private static Task<TResult> Run<T, TResult>(IQueryable<T> source, Func<IQueryable<T>, TResult> terminal, CancellationToken cancellationToken) =>
        Run<T, TResult>(source, terminal.Method, [], cancellationToken);

    private static Task<TResult> Run<T, TArgument, TResult>(IQueryable<T> source, Func<IQueryable<T>, TArgument, TResult> terminal, TArgument argument, CancellationToken cancellationToken) =>
        Run<T, TResult>(source, terminal.Method, [Given(argument)], cancellationToken);

    private static Task<TResult> Run<T, TFirst, TSecond, TResult>(IQueryable<T> source, Func<IQueryable<T>, TFirst, TSecond, TResult> terminal, TFirst first, TSecond second, CancellationToken cancellationToken) =>
        Run<T, TResult>(source, terminal.Method, [Given(first), Given(second)], cancellationToken);

    private static async Task<TResult> Run<T, TResult>(IQueryable<T> source, MethodInfo terminal, Expression[] arguments, CancellationToken cancellationToken) =>
        await ProviderOf(source).ExecuteAsync<TResult>(Expression.Call(terminal, [source.Expression, .. arguments]), async: true, cancellationToken).ConfigureAwait(false);

    // A lambda is quoted, as LINQ's own methods do; anything else is the value it is.
    private static Expression Given<TArgument>(TArgument argument)
    {
        if (!typeof(LambdaExpression).IsAssignableFrom(typeof(TArgument))) return Expression.Constant(argument, typeof(TArgument));
        ArgumentNullException.ThrowIfNull(argument);
        return Expression.Quote((LambdaExpression)(object)argument);
    }

    // (A query of rows handed on as one of a supertype of theirs is still the query of the rows.)
    private static IBoundQuery Of<T>(IQueryable<T> source) => source as IBoundQuery ?? (IBoundQuery)ProviderOf(source).CreateQuery(source.Expression);

    private static QueryProvider ProviderOf<T>(IQueryable<T> source)
    {
        ArgumentNullException.ThrowIfNull(source);
        return source.Provider as QueryProvider
            ?? throw new InvalidOperationException($"The query is not the managed engine's to await: its provider is {source.Provider.GetType().Name}. Start it with AsQuery().");
    }
}
