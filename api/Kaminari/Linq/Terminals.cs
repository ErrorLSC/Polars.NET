using System.Linq.Expressions;
using System.Reflection;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Mapping;

namespace Kaminari.Linq;

/// <summary>
/// The queries that end in one value (<c>Count</c>, <c>First</c>, <c>Sum</c>, ...), planned by the compiler: the engine works the
/// value out, or chooses the one row it is. Nothing is worked out here over the rows of the query, but whether two sequences are
/// equal: that is the elements' own <c>Equals</c>, asked of both as they come.
/// </summary>
internal static class Terminals
{
    private static readonly MethodInfo SameRowsOf = typeof(Terminals).GetMethod(nameof(SameRows), BindingFlags.NonPublic | BindingFlags.Static)!;

    public static T Execute<T>(QueryProvider provider, MethodCallExpression call)
    {
        PlannedScalar<T> planned = QueryCompiler.PlanScalar<T>(EngineBackend.Instance, provider, call);
        NullFolding folding = PlanRun.Folding(planned.RowsMayBeMissing);
        switch (planned.Query.Terminal)
        {
            case ScalarTerminal.Constant known:
                return Finish(known.value);
            case ScalarTerminal.Replanned other:
                return other.negated ? Finish(!provider.Execute<bool>(other.terminal)) : provider.Execute<T>(other.terminal);
            case ScalarTerminal.HasRows some:
                return Finish(PlanRun.HasRows(Bound(some.plan)));
            case ScalarTerminal.RowCount count:
                return Finish(PlanRun.TryValue(Bound(count.plan), out long rows) ? rows : 0L);
            case ScalarTerminal.ScalarValue single:
                return PlanRun.TryValue(Bound(single.plan), out T value) ? value : Finish(null);
            case ScalarTerminal.OverElements { few: true } made:
                return Finish(made.compute.Invoke(provider.CreateQuery(made.source)));
            case ScalarTerminal.OverElements made:
                throw NotTheEngines(provider, call, made.source);
            case ScalarTerminal.FramesEqual both:
                return Finish(SequenceEqual(both.left, both.right));
            case ScalarTerminal.Rows { op: RowsOp.SequenceEqualPlan { comparer: null } other } both:
                return Finish(SequenceEqual(both.plan, other.other));
            case ScalarTerminal.Rows { op: RowsOp.RowFetch { predicate: null } fetch } chosen:
                return Fetched(PlanRun.Rows<T>(Bound(chosen.plan), folding), fetch);
            case ScalarTerminal.Rows { op: RowsOp.ElementAt or RowsOp.FirstRow } chosen:
                foreach (T row in PlanRun.Rows<T>(Bound(chosen.plan), folding)) return row;
                return planned.Query.Finish.Invoke(ScalarOutcome.NoRows);
            default:
                throw NotTheEngines(provider, call, null);
        }

        T Finish(object? value) => planned.Query.Finish.Invoke(ScalarOutcome.NewValue(value));

        // (The terminal stands on a finished plan, which it may free of its rows' order.)
        CompiledQuery Bound(LogicalPlan plan) =>
            PlanRun.Bind(PlanOptimizer.PrepareScalarPlan(EngineBackend.Instance, planned.Sources, plan), planned.Sources, provider.Options);

        bool SequenceEqual(LogicalPlan left, LogicalPlan right)
        {
            Type element = call.Method.GetGenericArguments()[0];
            if (ComparesByReference(element))
                throw Refusals.Client($"SequenceEqual compares elements of {element.Name} by reference, as {element.Name} does not override Equals: a query's elements are new objects, equal to no others. Select the members to compare, or make {element.Name} a record.");
            return (bool)SameRowsOf.MakeGenericMethod(element).Invoke(null, BindingFlags.DoNotWrapExceptions, null, [Bound(left), Bound(right), folding], null)!;
        }
    }

    // The one row a plan was cut down to, or the two that say there is more than one: LINQ's own operators say what fails, and how.
    private static T Fetched<T>(IEnumerable<T> rows, RowsOp.RowFetch fetch) => (fetch.kindName, fetch.isOrDefault) switch
    {
        ("Single", false) => rows.Single(),
        ("Single", true) => rows.SingleOrDefault(Default<T>(fetch.defaultValue)),
        (_, false) => rows.First(),
        _ => rows.FirstOrDefault(Default<T>(fetch.defaultValue)),
    };

    private static T Default<T>(object? given) => given is T value ? value : default!;

    private static bool SameRows<T>(CompiledQuery left, CompiledQuery right, NullFolding folding) =>
        PlanRun.Rows<T>(left, folding).SequenceEqual(PlanRun.Rows<T>(right, folding));

    private static bool ComparesByReference(Type element) =>
        !element.IsValueType && element.GetMethod(nameof(Equals), [typeof(object)])!.DeclaringType is var declaring && (declaring == typeof(object) || declaring == typeof(System.Array));

    // A value the client would have to work out over all rows: what stands in the way is the source's to say, where it cannot run itself.
    private static QueryRefusedException NotTheEngines(QueryProvider provider, MethodCallExpression call, Expression? source)
    {
        if (call.Method.Name == nameof(Queryable.Aggregate)) return Refusals.Fold();
        if (source is not null && provider.CreateQuery(source) is IBoundQuery query) query.EnsureRuns();
        return Refusals.Client($"{call.Method.Name} reads the rows by a function or a comparer the engine does not have: {string.Join(", ", call.Arguments.Skip(1))}.");
    }
}

/// <summary>A query that can say whether the engine runs it.</summary>
internal interface IBoundQuery
{
    /// <exception cref="QueryRefusedException">It does not.</exception>
    void EnsureRuns();
}
