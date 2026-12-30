using System.Linq.Expressions;
using Kaminari.Samidare;

namespace Kaminari.Linq;

/// <summary>
/// Joins by the nearest row, as SQL's <c>ASOF JOIN</c>: each row of a query with the one row of another that comes nearest to it, such as the last quote before each trade.
/// <code>
/// trades.AsOfLeftJoin(quotes,
///     (t, q) => t.Symbol == q.Symbol &amp;&amp; t.Time >= q.Time,
///     (t, q) => new { t.Id, Price = q == null ? (double?)null : q.Price })
/// </code>
/// The condition is parts joined by <c>&amp;&amp;</c>:
/// <list type="bullet">
/// <item>One inequality between the two rows, by which the nearest is chosen: <c>t.Time >= q.Time</c> takes the last inner row up to the outer one's time, <c>t.Time &lt;= q.Time</c> the first from it on;
/// <c>></c> and <c>&lt;</c> leave out an equal time.</item>
/// <item>Any number of equalities between them, also none. A null is equal to nothing here, as in every join.</item>
/// <item>Tests of one row alone, asked before the nearest one is looked for: with <c>q.Price > 0</c> it is the last quote that has a price.</item>
/// <item>How far apart the two may lie at most: <c>t.Time - q.Time &lt;= TimeSpan.FromMinutes(5)</c>, the later less the earlier; or as a second bound, <c>t.Time &lt;= q.Time.AddMinutes(5)</c>.</item>
/// </list>
/// Neither side has to be sorted. The outer rows keep their order. Of several inner rows at one time the last that comes is taken, or the first looking ahead.
/// </summary>
public static class AsOfJoinExtensions
{
    /// <summary>Each outer row that has a nearest inner row, with it. See <see cref="AsOfJoinExtensions"/> for what the condition may say.</summary>
    /// <param name="outer">The query whose rows are each given at most once.</param>
    /// <param name="inner">The rows the nearest is looked for in: a query, or rows in memory.</param>
    /// <param name="condition">Which row is the nearest: <c>(t, q) => t.Symbol == q.Symbol &amp;&amp; t.Time >= q.Time</c>.</param>
    /// <param name="resultSelector">What is made of the two.</param>
    /// <exception cref="ArgumentException">The condition says something else than <see cref="AsOfJoinExtensions"/> tells, or <paramref name="outer"/> is no query of the engine.</exception>
    public static IQueryable<TResult> AsOfJoin<TOuter, TInner, TResult>(
        this IQueryable<TOuter> outer,
        IEnumerable<TInner> inner,
        Expression<Func<TOuter, TInner, bool>> condition,
        Expression<Func<TOuter, TInner, TResult>> resultSelector) =>
        Joined<TOuter, TInner, TResult>(outer, inner, condition, resultSelector, AsOfJoin<TOuter, TInner, TResult>);

    /// <inheritdoc cref="AsOfJoin{TOuter, TInner, TResult}"/>
    /// <summary>Each outer row that has a nearest inner row, and that row, as a pair. See <see cref="AsOfJoinExtensions"/> for what the condition may say.</summary>
    public static IQueryable<(TOuter Outer, TInner Inner)> AsOfJoin<TOuter, TInner>(
        this IQueryable<TOuter> outer,
        IEnumerable<TInner> inner,
        Expression<Func<TOuter, TInner, bool>> condition) =>
        outer.AsOfJoin(inner, condition, static (o, i) => ValueTuple.Create(o, i));

    /// <summary>Every outer row once, with the inner row nearest to it, or with null (the default of a struct) where it has none. See <see cref="AsOfJoinExtensions"/> for what the condition may say.</summary>
    /// <inheritdoc cref="AsOfJoin{TOuter, TInner, TResult}"/>
    public static IQueryable<TResult> AsOfLeftJoin<TOuter, TInner, TResult>(
        this IQueryable<TOuter> outer,
        IEnumerable<TInner> inner,
        Expression<Func<TOuter, TInner, bool>> condition,
        Expression<Func<TOuter, TInner?, TResult>> resultSelector) =>
        Joined<TOuter, TInner, TResult>(outer, inner, condition, resultSelector, AsOfLeftJoin<TOuter, TInner, TResult>);

    /// <summary>Every outer row once, and the inner row nearest to it, or null (the default of a struct) where it has none, as a pair. See <see cref="AsOfJoinExtensions"/> for what the condition may say.</summary>
    /// <inheritdoc cref="AsOfJoin{TOuter, TInner, TResult}"/>
    public static IQueryable<(TOuter Outer, TInner? Inner)> AsOfLeftJoin<TOuter, TInner>(
        this IQueryable<TOuter> outer,
        IEnumerable<TInner> inner,
        Expression<Func<TOuter, TInner, bool>> condition) =>
        outer.AsOfLeftJoin(inner, condition, static (o, i) => ValueTuple.Create(o, i));

    private static IQueryable<TResult> Joined<TOuter, TInner, TResult>(
        IQueryable<TOuter> outer,
        IEnumerable<TInner> inner,
        Expression<Func<TOuter, TInner, bool>> condition,
        LambdaExpression resultSelector,
        Delegate join)
    {
        ArgumentNullException.ThrowIfNull(outer);
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(resultSelector);
        // (LINQ to Objects has no such join, and would call this method again for each run of it.)
        if (outer.Provider is not QueryProvider) throw new ArgumentException("The outer rows are not a query of the engine: begin with rows.AsQuery() or Query.Scan...", nameof(outer));
        AsOfConditions.split(condition); // Refused here, where it is written, and not as the query runs.
        return outer.Provider.CreateQuery<TResult>(Expression.Call(
            join.Method,
            outer.Expression,
            inner is IQueryable<TInner> query ? query.Expression : Expression.Constant(inner, typeof(IEnumerable<TInner>)),
            Expression.Quote(condition),
            Expression.Quote(resultSelector)));
    }
}
