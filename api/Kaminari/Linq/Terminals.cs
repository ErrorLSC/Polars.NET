using System.Collections;
using System.Linq.Expressions;
using Kaminari.Generated;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Marshalling;

namespace Kaminari.Linq;

/// <summary>
/// The queries that end in one value (<c>Count</c>, <c>First</c>, <c>Sum</c>, ...), planned by the compiler: the engine works the
/// value out, or chooses the one row it is. Nothing is worked out here over the rows of the query, but whether two sequences are
/// equal: that is the elements' own <c>Equals</c>, asked of both as they come.
/// </summary>
internal static class Terminals
{
    /// <summary>The value; without <paramref name="async"/> the task is done when it returns.</summary>
    public static async ValueTask<T> ExecuteAsync<T>(QueryProvider provider, MethodCallExpression call, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (QueryCall.NameOf(call) == nameof(Queryable.Aggregate)) return await FoldAsync<T>(provider, call, async, cancellationToken).ConfigureAwait(false);
        PlannedScalar<T> planned = await LiveTables.PlanAsync(() => QueryCompiler.PlanScalar<T>(EngineBackend.Instance, provider, call), async, cancellationToken).ConfigureAwait(false);
        RowReading reading = RowReading.Of(planned.RowsMayBeMissing);
        switch (planned.Query.Terminal)
        {
            case ScalarTerminal.Constant known:
                return Finish(known.value);
            case ScalarTerminal.Replanned other:
                return other.negated ? Finish(!await provider.ExecuteAsync<bool>(other.terminal, async, cancellationToken).ConfigureAwait(false)) : await provider.ExecuteAsync<T>(other.terminal, async, cancellationToken).ConfigureAwait(false);
            case ScalarTerminal.HasRows some:
                return Finish(await PlanRun.HasRowsAsync(Bound(some.plan), async, cancellationToken).ConfigureAwait(false));
            case ScalarTerminal.RowCount count:
                return Finish((await PlanRun.ValueAsync<long>(Bound(count.plan), async, cancellationToken).ConfigureAwait(false)).Value);
            case ScalarTerminal.ScalarValue single:
                return await PlanRun.ValueAsync<T>(Bound(single.plan), async, cancellationToken).ConfigureAwait(false) is (true, var value) ? value : Finish(null);
            case ScalarTerminal.OverElements { few: true } made:
                return Finish(made.compute.Invoke(await ((IBoundQuery)provider.CreateQuery(made.source)).ElementsAsync(async, cancellationToken).ConfigureAwait(false)));
            case ScalarTerminal.OverElements made:
                throw NotTheEngines(provider, call, made.source);
            case ScalarTerminal.FramesEqual both:
                return Finish(await SequenceEqual(both.left, both.right).ConfigureAwait(false));
            case ScalarTerminal.Rows { op: RowsOp.SequenceEqualPlan { comparer: null } other } both:
                return Finish(await SequenceEqual(both.plan, other.other).ConfigureAwait(false));
            case ScalarTerminal.Rows { op: RowsOp.RowFetch { predicate: null } fetch } chosen:
                return Fetched(await PlanRun.ListAsync<T>(Bound(chosen.plan), reading, 2, async, cancellationToken).ConfigureAwait(false), fetch);
            case ScalarTerminal.Rows { op: RowsOp.ElementAt or RowsOp.FirstRow } chosen:
                return await PlanRun.ListAsync<T>(Bound(chosen.plan), reading, 1, async, cancellationToken).ConfigureAwait(false) is [var row] ? row : planned.Query.Finish.Invoke(ScalarOutcome.NoRows);
            default:
                throw NotTheEngines(provider, call, null);
        }

        T Finish(object? value) => planned.Query.Finish.Invoke(ScalarOutcome.NewValue(value));

        // (The terminal stands on a finished plan, which it may free of its rows' order.)
        CompiledQuery Bound(LogicalPlan plan) =>
            PlanRun.Bind(PlanOptimizer.PrepareScalarPlan(EngineBackend.Instance, planned.Sources, plan), planned.Sources, provider.Options, planned.InOrder);

        ValueTask<bool> SequenceEqual(LogicalPlan left, LogicalPlan right)
        {
            Type element = QueryCall.Of(call)!.Value.Types[0];
            if (ClrTypeHelper.ComparesByReference(element))
            {
                string name = ClrTypeHelper.NameOf(element);
                throw Refusals.Client($"SequenceEqual compares elements of {name} by reference, as {name} does not override Equals: a query's elements are new objects, equal to no others. Select the members to compare, or make {name} a record.");
            }
            return ElementCode.Of(element).SameRowsAsync(Bound(left), Bound(right), reading, async, cancellationToken);
        }
    }

    // The state all rows lead to, as the one row of a query over the group they are.
    private static async ValueTask<T> FoldAsync<T>(QueryProvider provider, MethodCallExpression call, bool async, CancellationToken cancellationToken)
    {
        QueryTypes.Lambda<Func<object, T>>(); // (the selection of the state, of the group)
        var (fold, ofNone) = QueryCompiler.FoldOfAllRows(call);
        List<T> folded = await ((IBoundQuery)provider.CreateQuery<T>(fold)).ListAsync<T>(async, cancellationToken).ConfigureAwait(false);
        return folded is [var last] ? last : ofNone is not null ? (T)ofNone()! : throw new InvalidOperationException("Sequence contains no elements");
    }

    // The one row a plan was cut down to, or the two that say there is more than one: LINQ's own operators say what fails, and how.
    private static T Fetched<T>(List<T> rows, RowsOp.RowFetch fetch) => (fetch.kindName, fetch.isOrDefault) switch
    {
        ("Single", false) => rows.Single(),
        ("Single", true) => rows.SingleOrDefault(Default<T>(fetch.defaultValue)),
        (_, false) => rows.First(),
        _ => rows.FirstOrDefault(Default<T>(fetch.defaultValue)),
    };

    private static T Default<T>(object? given) => given is T value ? value : default!;

    // A value the client would have to work out over all rows: what stands in the way is the source's to say, where it cannot run itself.
    private static QueryRefusedException NotTheEngines(QueryProvider provider, MethodCallExpression call, Expression? source)
    {
        string name = QueryCall.NameOf(call);
        if (source is not null && provider.CreateQuery(source) is IBoundQuery query) query.EnsureRuns();
        return Refusals.Client($"{name} reads the rows by a function or a comparer the engine does not have: {string.Join(", ", call.Arguments.Skip(1))}.");
    }
}

/// <summary>A query whose elements' type is not known where it is run.</summary>
internal interface IBoundQuery
{
    /// <exception cref="QueryRefusedException">It does not.</exception>
    void EnsureRuns();

    /// <summary>What gives its rows, to be handed on as columns and not as objects; without <paramref name="async"/> the task is done when it returns.</summary>
    /// <exception cref="QueryRefusedException">The query does not run, or its elements are made of the rows.</exception>
    ValueTask<PlannedRows> PlannedAsync(bool async, CancellationToken cancellationToken);

    /// <summary>What gives the rows the elements are, or are made of.</summary>
    /// <exception cref="QueryRefusedException">The query does not run.</exception>
    PlannedRows Beneath();

    /// <summary>Its elements in a list of their type; without <paramref name="async"/> the task is done when it returns.</summary>
    ValueTask<IEnumerable> ElementsAsync(bool async, CancellationToken cancellationToken);

    /// <summary>Its elements as <typeparamref name="TAs"/>, a type they are of: the query is compiled and refused here.</summary>
    IEnumerator<TAs> Elements<TAs>();

    /// <summary>The same, awaited: compiled and refused as the first is asked for.</summary>
    IAsyncEnumerable<TAs> ElementsAsync<TAs>(CancellationToken cancellationToken);

    /// <summary>The same in a list; without <paramref name="async"/> the task is done when it returns.</summary>
    ValueTask<List<TAs>> ListAsync<TAs>(bool async, CancellationToken cancellationToken);
}
