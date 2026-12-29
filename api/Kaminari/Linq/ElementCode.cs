using System.Collections;
using System.Linq.Expressions;
using Kaminari.Generated;
using Kaminari.Inazuma;

namespace Kaminari.Linq;

/// <summary>What is made for a type of elements known only as a query runs, by code of that type: told by generated code (<see cref="QueryTypes"/>), else made by reflection.</summary>
internal abstract class ElementCode
{
    /// <summary>The code of <paramref name="element"/>.</summary>
    public static ElementCode Of(Type element) =>
        QueryTypes.OfElement(element) ?? (ElementCode)Activator.CreateInstance(typeof(ElementCode<>).MakeGenericType(element))!;

    public abstract IQueryable Query(QueryProvider provider, Expression expression);

    /// <summary>The rows of a collection as a table; one of another element type (object[], a base class) is read through a cast.</summary>
    public abstract IBatchSource Rows(IEnumerable rows);

    public abstract IBoundQuery Chunks(IBoundQuery rows, int size);

    public abstract ValueTask<object?> ExecuteAsync(QueryProvider provider, Expression expression, bool async, CancellationToken cancellationToken);

    public abstract ValueTask<bool> SameRowsAsync(CompiledQuery left, CompiledQuery right, RowReading reading, bool async, CancellationToken cancellationToken);
}

/// <inheritdoc/>
internal sealed class ElementCode<T> : ElementCode
{
    public override IQueryable Query(QueryProvider provider, Expression expression) => new Query<T>(provider, expression);

    public override IBatchSource Rows(IEnumerable rows) => new RowsSource<T>(rows as IEnumerable<T> ?? rows.Cast<T>());

    public override IBoundQuery Chunks(IBoundQuery rows, int size) => new ChunksQuery<T>(rows, size);

    public override async ValueTask<object?> ExecuteAsync(QueryProvider provider, Expression expression, bool async, CancellationToken cancellationToken) =>
        await provider.ExecuteAsync<T>(expression, async, cancellationToken).ConfigureAwait(false);

    public override ValueTask<bool> SameRowsAsync(CompiledQuery left, CompiledQuery right, RowReading reading, bool async, CancellationToken cancellationToken) =>
        PlanRun.SameRowsAsync<T>(left, right, reading, async, cancellationToken);
}

/// <summary>The same of the two types of a group.</summary>
internal abstract class GroupCode
{
    /// <summary>The code of the groups <paramref name="grouping"/>, an <c>IGrouping</c>.</summary>
    public static GroupCode Of(Type grouping) =>
        QueryTypes.OfGroups(grouping) ?? (GroupCode)Activator.CreateInstance(typeof(GroupCode<,>).MakeGenericType(grouping.GetGenericArguments()))!;

    public abstract IBoundQuery Groups(QueryProvider provider, Expression groups);
}

/// <inheritdoc/>
internal sealed class GroupCode<TKey, TElement> : GroupCode
{
    public override IBoundQuery Groups(QueryProvider provider, Expression groups) => new GroupsQuery<TKey, TElement>(provider, groups);
}
