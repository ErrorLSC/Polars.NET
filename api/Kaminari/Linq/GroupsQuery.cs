using System.Collections;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Kaminari.Samidare;

namespace Kaminari.Linq;

/// <summary>A group as the engine gives it: its key and a list of its rows.</summary>
internal sealed class GroupRow<TKey, TElement>
{
    public TKey Key { get; set; } = default!;
    public TElement[] Rows { get; set; } = [];
}

/// <summary>
/// A query whose elements are groups: the engine makes of each group a row of its key and the list of its rows, and each such row is
/// handed on as the group.
/// </summary>
[UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The members named by the lambda are those of GroupRow, set by generated code too (QueryTypes.Group).")]
internal sealed class GroupsQuery<TKey, TElement>(QueryProvider provider, Expression groups) : IBoundQuery
{
    private readonly IBoundQuery _rows = new Query<GroupRow<TKey, TElement>>(provider, Queryable.Select(
        new Query<IGrouping<TKey, TElement>>(provider, groups), static g => new GroupRow<TKey, TElement> { Key = g.Key, Rows = g.ToArray() }).Expression);

    private static IGrouping<TKey, TElement> Group(GroupRow<TKey, TElement> row) => new MaterializedGrouping<TKey, TElement>(row.Key, row.Rows);

    public void EnsureRuns() => _rows.EnsureRuns();

    public ValueTask<PlannedRows> PlannedAsync(bool async, CancellationToken cancellationToken) => throw Refusals.Elements("groups of rows (IGrouping)");

    public PlannedRows Beneath() => _rows.Beneath();

    public async ValueTask<IEnumerable> ElementsAsync(bool async, CancellationToken cancellationToken) =>
        await ListAsync<IGrouping<TKey, TElement>>(async, cancellationToken).ConfigureAwait(false);

    public IEnumerator<TAs> Elements<TAs>()
    {
        // (Compiled and refused here, not as the first group is asked for.)
        return Groups(_rows.Elements<GroupRow<TKey, TElement>>());

        static IEnumerator<TAs> Groups(IEnumerator<GroupRow<TKey, TElement>> rows)
        {
            using (rows)
            {
                while (rows.MoveNext()) yield return (TAs)Group(rows.Current);
            }
        }
    }

    public async IAsyncEnumerable<TAs> ElementsAsync<TAs>([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (GroupRow<TKey, TElement> row in _rows.ElementsAsync<GroupRow<TKey, TElement>>(cancellationToken).ConfigureAwait(false)) yield return (TAs)Group(row);
    }

    public async ValueTask<List<TAs>> ListAsync<TAs>(bool async, CancellationToken cancellationToken) =>
        [.. (await _rows.ListAsync<GroupRow<TKey, TElement>>(async, cancellationToken).ConfigureAwait(false)).Select(static row => (TAs)Group(row))];
}

internal static class GroupsQuery
{
    /// <summary>The query <paramref name="expression"/> of <paramref name="element"/>s run as one of groups; null where they are none.</summary>
    public static IBoundQuery? TryCreate(QueryProvider provider, Expression expression, Type element) =>
        QueryCompiler.IsGroupingType(element)
            ? GroupCode.Of(element).Groups(provider, expression)
            : null;
}
