using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Marshalling;
using Microsoft.FSharp.Collections;

namespace Kaminari;

/// <summary>The order a caller says the rows of a table are stored in, said as the query that would sort them so.</summary>
internal static class StoredOrder
{
    /// <summary><paramref name="table"/> with its rows said to come as <paramref name="sortedBy"/> would give them; null: as it is.</summary>
    /// <exception cref="ArgumentException">What is said is more than an order by members of the rows.</exception>
    public static IBatchSource Of<T>(IBatchSource table, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy)
    {
        if (sortedBy is null) return table;
        IOrderedQueryable<T> sorted = sortedBy(new Query<T>(new QueryProvider(table, null), null));
        ArgumentNullException.ThrowIfNull(sorted, nameof(sortedBy));
        CompiledLogicalQuery compiled = QueryCompiler.Compile(EngineBackend.Instance, table, typeof(T), sorted.Expression, false, false).Compiled;
        if (compiled.Residual.IsLinqToObjects || compiled.Plan is not LogicalPlan.Sort { input: LogicalPlan.Scan } sort || !sort.orderings.All(static o => o.Expr is ScalarExpr.Column))
        {
            throw new ArgumentException($"The order the rows are stored in is said by members of {ClrTypeHelper.NameOf(typeof(T))} alone, each as it is: rows => rows.OrderBy(r => r.Day).ThenByDescending(r => r.Id), not {sorted.Expression}.", nameof(sortedBy));
        }
        return new OrderedBatchSource(table, ListModule.OfSeq(sort.orderings.Select(static o => new ColumnOrder(((ScalarExpr.Column)o.Expr).name, o.Descending, Microsoft.FSharp.Core.FSharpValueOption<bool>.Some(o.NullsLast)))));
    }
}
