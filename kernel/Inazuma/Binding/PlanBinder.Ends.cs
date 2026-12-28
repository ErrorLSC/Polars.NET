using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// Rows wanted from the end: a source that can (<see cref="IBatchSource.ReadsFromEnd"/>) is read from its last row, through whatever looks at each row by
/// itself, and what is asked of the rows turned round is asked of their first ones. The last n rows are then the first n read, turned
/// round again, and nothing before them is read; the rows turned round are held by no one.
/// A sort by the order the rows are stored in the other way round is such a read too, rows equal in its keys turned back (<see cref="TurnedInput"/>).
/// Where it is known how many rows there are (<see cref="IBatchSource.ExactRows"/>) the last n are those behind the others: read forward, passing over these, and held by no one.
/// </summary>
internal sealed partial class PlanBinder
{
    private bool _fromEnd; // the node bound is to give its rows from the last to the first: one that Turns
    private (long Skip, long Take)? _window; // of the rows of the scan beneath the node bound, those that are read: beneath one whose RowsOf are known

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

            // Of the last n rows the first few: those that would lie before the first row are none.
            case LogicalPlan.Limit { offset: < 0, count: > 0 } last when RowsOf(last.input) is { } all:
                rows = Within(last.input, all + last.offset, all + last.offset + last.count);
                return true;

            case LogicalPlan.SkipLast shorter when !_fromEnd && RowsOf(shorter.input) is { } all:
                rows = Within(shorter.input, 0, all - shorter.count);
                return true;

            case LogicalPlan.Limit { offset: < 0, count: > 0 } last when Turns(last.input):
                rows = FromEnd(last.input) is { } ends && Last(ends, last) is var few ? Behind(few, new KeepSink(Columns(few), turned: true)) : null;
                return true;

            // Rows stored in the order asked for the other way round: a sort would hold them all.
            case LogicalPlan.Sort sort when !_fromEnd && TurnedKeys(sort, out int leaned) is { Length: > 0 } keys:
                rows = FromEnd(sort.input) is { } stored ? TiesTurned(stored, keys, leaned) : null;
                return true;

            default:
                return false;
        }

        // The rows read from the end, those equal in the keys as they are stored.
        Bound TiesTurned(Bound stored, string[] keys, int leaned)
        {
            if (leaned >= 0) _inOrder.Add(leaned);
            return Moved(stored, new(_unsupported) { Turned = new(stored.Draft, Carried(stored), [.. keys.Select(stored.Scope.FindOnly)]) });
        }

        Bound? FromEnd(LogicalPlan input)
        {
            _fromEnd = true;
            Bound? turned = Node(input);
            _fromEnd = false;
            return turned;
        }

        // The rows from one number up to another, of those there are.
        Bound? Within(LogicalPlan input, long from, long to)
        {
            from = Math.Max(0, from);
            _window = (from, Math.Max(0, to - from));
            Bound? some = Node(input);
            _window = null;
            return some;
        }

        // Of the last n rows the first few: of the first n read those that come last.
        static Bound Last(Bound turned, LogicalPlan.Limit last) => Limited(turned, Math.Max(0, -last.offset - last.count), Math.Min(-last.offset, last.count));
    }

    /// <summary>
    /// The columns whose ties are to be turned back for the rows <paramref name="sort"/> reads, taken from the last to the first, to be those it gives: the
    /// first of the order they are stored in, which it asks for the other way round (<see cref="RowOrders.Turned"/>); none: they are sorted.
    /// </summary>
    private string[] TurnedKeys(LogicalPlan.Sort sort, out int leaned)
    {
        leaned = -1;
        if (!(_merge || _group) || !Turns(sort.input)) return [];
        string[] keys = [.. sort.orderings.Take(_orders.Turned(sort, out leaned)).Select(static o => ((ScalarExpr.Column)o.Expr).name)];
        LogicalField[] fields = [.. IrOps.InferSchema(sort.input).Fields];
        return keys.All(key => fields.Where(f => f.Name == key).ToArray() is [{ DataType: LogicalType.Arrow { arrowType: var type } }] && type is not NullType && ArrowOrder.CanOrder(type)) ? keys : [];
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

    /// <summary>
    /// How many rows <paramref name="plan"/> has, where they are those of a source that knows how many it has, each looked at by itself; else null.
    /// (A source that checks its order looks at the rows it reads: it is not to pass over any.)
    /// </summary>
    private long? RowsOf(LogicalPlan plan) => plan switch
    {
        LogicalPlan.Scan { source: LogicalPlanSource.Slot slot } => (uint)slot.index < (uint)_sources.Count && _sources[slot.index] is SourceBinding.Table { source: IBatchSource { ChecksOrder: false } source } ? source.ExactRows : null,
        LogicalPlan.Shared shared when _uses[shared.id] == 1 => RowsOf(shared.input),
        LogicalPlan.Project project when project.projections.All(static p => IsOfItsRow(p.Item2)) => RowsOf(project.input),
        LogicalPlan.WithColumns with when with.columns.All(static c => IsOfItsRow(c.Item2)) => RowsOf(with.input),
        LogicalPlan.Rename rename => RowsOf(rename.input),
        LogicalPlan.Sort sort when (_merge || _group) && _orders.Sorted(sort, out _) => RowsOf(sort.input),
        _ => null,
    };

    /// <summary>Whether an expression's value for a row is made of that row alone.</summary>
    private static bool IsOfItsRow(ScalarExpr e) => !ReadsOtherRows(e) && !IsReadItsOwnWay(e);

    private static bool IsReadItsOwnWay(ScalarExpr e) => ReadsRowsItsOwnWay(e) || ScalarExprOps.children(e).Any(IsReadItsOwnWay);
}
