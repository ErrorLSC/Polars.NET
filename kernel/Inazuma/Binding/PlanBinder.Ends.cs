using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// Rows wanted from the end: a source that can (<see cref="IBatchSource.ReadsFromEnd"/>) is read from its last row, through whatever looks at each row by
/// itself, and what is asked of the rows turned round is asked of their first ones. The last n rows are then the first n read, turned
/// round again, and nothing before them is read; the rows turned round are held by no one.
/// </summary>
internal sealed partial class PlanBinder
{
    private bool _fromEnd; // the node bound is to give its rows from the last to the first: one that Turns

    /// <summary>
    /// Binds <paramref name="plan"/> where it wants rows from the end of a source that is read from there, or is on the way to one;
    /// false: neither, nothing is done.
    /// </summary>
    private bool ReadFromEnd(LogicalPlan plan, out Bound? rows)
    {
        rows = null;
        switch (plan)
        {
            // Turned round twice.
            case LogicalPlan.Reverse twice when _fromEnd:
                _fromEnd = false;
                rows = Node(twice.input);
                _fromEnd = true;
                return true;

            case LogicalPlan.Limit last when _fromEnd:
                rows = Node(last.input) is { } input ? Last(input, last) : null;
                return true;

            case LogicalPlan.Reverse turned when Turns(turned.input):
                rows = FromEnd(turned.input);
                return true;

            case LogicalPlan.Limit { input: LogicalPlan.Reverse of, offset: >= 0, count: > 0 } first when Turns(of.input):
                rows = FromEnd(of.input) is { } back ? Limited(back, first.offset, first.count) : null;
                return true;

            case LogicalPlan.Limit { offset: < 0, count: > 0 } last when Turns(last.input):
                rows = FromEnd(last.input) is { } ends && Last(ends, last) is var few ? Behind(few, new KeepSink(Columns(few), turned: true)) : null;
                return true;

            default:
                return false;
        }

        Bound? FromEnd(LogicalPlan input)
        {
            _fromEnd = true;
            Bound? turned = Node(input);
            _fromEnd = false;
            return turned;
        }

        // Of the last n rows the first few: of the first n read those that come last.
        static Bound Last(Bound turned, LogicalPlan.Limit last) => Limited(turned, Math.Max(0, -last.offset - last.count), Math.Min(-last.offset, last.count));
    }

    /// <summary>Whether <paramref name="plan"/>'s rows can be had from the last to the first by reading its source so.</summary>
    private bool Turns(LogicalPlan plan) => plan switch
    {
        LogicalPlan.Scan { source: LogicalPlanSource.Slot slot } => (uint)slot.index < (uint)_sources.Count && _sources[slot.index] is SourceBinding.Table { source: IBatchSource { ReadsFromEnd: true } },
        LogicalPlan.Shared shared => _uses[shared.id] == 1 && Turns(shared.input),
        LogicalPlan.Filter filter => IsOfItsRow(filter.predicate) && Turns(filter.input),
        LogicalPlan.Project project => project.projections.All(static p => IsOfItsRow(p.Item2)) && Turns(project.input),
        LogicalPlan.WithColumns with => with.columns.All(static c => IsOfItsRow(c.Item2)) && Turns(with.input),
        LogicalPlan.Rename rename => Turns(rename.input),
        LogicalPlan.Limit { offset: < 0, count: > 0 } last => Turns(last.input),
        LogicalPlan.Reverse => true, // what is turned round there comes as it is
        // One that is left out: the rows come in its order, equal ones as they lie, and turned round so do they.
        LogicalPlan.Sort sort => (_merge || _group) && _orders.Sorted(sort, out _) && Turns(sort.input),
        _ => false,
    };

    /// <summary>Whether an expression's value for a row is made of that row alone.</summary>
    private static bool IsOfItsRow(ScalarExpr e) => !ReadsOtherRows(e) && !IsReadItsOwnWay(e);

    private static bool IsReadItsOwnWay(ScalarExpr e) => ReadsRowsItsOwnWay(e) || ScalarExprOps.children(e).Any(IsReadItsOwnWay);
}
