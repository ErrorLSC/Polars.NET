using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// The first few rows by some columns of a table of many (<c>SELECT * … ORDER BY x LIMIT 10</c>): which rows they are is found by the columns of the filter
/// and the order alone, by the rows' numbers, and the other columns are then read of these rows alone (<see cref="LateRowsSource"/>). Decoded with the
/// others, as the rows come, they would be decoded of every row the filter keeps, and most thrown away.
/// </summary>
internal static class LateColumns
{
    /// <summary>
    /// <paramref name="plan"/> with such rows as a table of their own, the one behind <paramref name="sources"/>; null: it has none, or they are had as cheaply without.
    /// Looked for on the way from the plan's root alone, where only nodes of one input lie before them.
    /// </summary>
    /// <param name="plan">The plan, optimized.</param>
    /// <param name="sources">The tables, by slot.</param>
    /// <param name="inOrder">The slots of those whose order the plan leans on.</param>
    /// <param name="options">How the rows are found.</param>
    /// <param name="wanted">The names of its columns that are read of it; null: all.</param>
    public static (LogicalPlan Plan, IBatchSource Rows)? Of(LogicalPlan plan, IReadOnlyList<SourceBinding> sources, IReadOnlyCollection<int>? inOrder, EngineOptions options, HashSet<string>? wanted = null)
    {
        switch (plan)
        {
            case LogicalPlan.Project p:
                return Of(p.input, sources, inOrder, options, [.. p.projections.SelectMany(static c => ScalarExprOps.collectColumns(c.Item2))]) is var (projected, a) ? (LogicalPlan.NewProject(projected, p.projections), a) : null;
            case LogicalPlan.WithColumns w:
                return Of(w.input, sources, inOrder, options) is var (widened, b) ? (LogicalPlan.NewWithColumns(widened, w.columns), b) : null;
            case LogicalPlan.Rename r:
                return Of(r.input, sources, inOrder, options) is var (renamed, c) ? (LogicalPlan.NewRename(renamed, r.existingNames, r.newNames), c) : null;
            // What is made of each row by itself may as well be made of those left.
            case LogicalPlan.Limit { input: LogicalPlan.Project made } few when made.projections.All(static p => IsOfItsRow(p.Item2)):
                return Of(LogicalPlan.NewProject(LogicalPlan.NewLimit(made.input, few.offset, few.count), made.projections), sources, inOrder, options);
            case LogicalPlan.Limit { offset: >= 0, count: > 0, input: LogicalPlan.Sort { orderings.IsEmpty: false } sort } limit:
                return FirstRows(limit, sort, sources, inOrder, options, wanted);
            default:
                return null;
        }
    }

    // (One that may fail is to fail for a row that is not among the first ones too, and a random value is to be made once.)
    private static bool IsOfItsRow(ScalarExpr e) => !ScalarExprOps.dependsOnOtherRows(e) && !ScalarExprOps.raises(e) && !ScalarExprOps.containsCallback(e);

    /// <summary>The rows beneath a sort.</summary>
    /// <param name="Numbered">Which they are, with a column of their numbers.</param>
    /// <param name="Picked">The same columns of the rows picked, no filter among them.</param>
    /// <param name="Columns">The table's columns that each is made of.</param>
    /// <param name="Read">The table's columns that filters read.</param>
    /// <param name="Source">The table.</param>
    private sealed record Rows(LogicalPlan Numbered, LogicalPlan Picked, Dictionary<string, HashSet<string>> Columns, HashSet<string> Read, INumberedRows Source)
    {
        public IEnumerable<string> MadeOf(ScalarExpr e) => ScalarExprOps.collectColumns(e).SelectMany(name => Columns.GetValueOrDefault(name, []));
    }

    private static (LogicalPlan, IBatchSource)? FirstRows(LogicalPlan.Limit limit, LogicalPlan.Sort sort, IReadOnlyList<SourceBinding> sources, IReadOnlyCollection<int>? inOrder, EngineOptions options,
        HashSet<string>? wanted)
    {
        const string number = "\0row"; // no one's name of a column
        if (sort.orderings.Any(static o => ScalarExprOps.dependsOnOtherRows(o.Expr)) || Beneath(sort.input) is not { } rows) return null;
        // A table in that order gives the first rows as it is read.
        if (rows.Source is ISourceOrdering { RowOrder: { IsEmpty: false } order } && sort.orderings.Head.Expr is ScalarExpr.Column first && rows.Columns.GetValueOrDefault(first.name, []).SetEquals([order.Head.Column])) return null;
        foreach (SortOrder o in sort.orderings) rows.Read.UnionWith(rows.MadeOf(o.Expr));

        // Without this, the late columns are decoded in each piece of the table; with it, in those the rows lie in, at worst one for each, where the others are decoded once more.
        long pieces = rows.Source.Pieces, late = rows.Columns.Where(c => wanted?.Contains(c.Key) != false).SelectMany(static c => c.Value).Distinct().Count(c => !rows.Read.Contains(c));
        if (late * (pieces - limit.count) <= 2 * limit.count * (long)rows.Read.Count) return null;
        LogicalPlan which = LogicalPlan.NewProject(LogicalPlan.NewLimit(LogicalPlan.NewSort(rows.Numbered, sort.orderings), limit.offset, limit.count), ListModule.OfArray([Tuple.Create(number, ScalarExpr.NewColumn(number))]));
        try
        {
            return (rows.Picked, new LateRowsSource(CompiledQuery.Create(which, [.. sources, SourceBinding.NewTable(rows.Source.Numbered(number))], options), rows.Source, limit.count));
        }
        catch (UnsupportedPlanException)
        {
            return null; // told of the whole plan, with whatever else of it is not supported
        }

        // Columns of a table, what is made of them row by row, and filters of a row by itself; null: something else.
        Rows? Beneath(LogicalPlan plan)
        {
            switch (plan)
            {
                case LogicalPlan.Scan { source: LogicalPlanSource.Slot slot } scan when (uint)slot.index < (uint)sources.Count && inOrder?.Contains(slot.index) != true
                    && sources[slot.index] is SourceBinding.Table { source: INumberedRows { Pieces: > 1 } source }:
                {
                    LogicalSchema numbered = new(ListModule.OfSeq(scan.schema.Fields.Append(new LogicalField(number, LogicalType.NewArrow(Int64Type.Default), false))));
                    LogicalPlanSource last = LogicalPlanSource.NewSlot(sources.Count);
                    return new(LogicalPlan.NewScan(last, numbered), LogicalPlan.NewScan(last, scan.schema), scan.schema.Fields.ToDictionary(static f => f.Name, static f => (HashSet<string>)[f.Name]), [], source);
                }

                case LogicalPlan.Filter filter when !ScalarExprOps.dependsOnOtherRows(filter.predicate) && Beneath(filter.input) is { } all:
                    all.Read.UnionWith(all.MadeOf(filter.predicate));
                    return all with { Numbered = LogicalPlan.NewFilter(all.Numbered, filter.predicate) };

                case LogicalPlan.Project project when project.projections.All(static p => IsOfItsRow(p.Item2)) && Beneath(project.input) is { } wide:
                    return wide with
                    {
                        Numbered = LogicalPlan.NewProject(wide.Numbered, ListModule.OfSeq(project.projections.Append(Tuple.Create(number, ScalarExpr.NewColumn(number))))),
                        Picked = LogicalPlan.NewProject(wide.Picked, project.projections),
                        Columns = project.projections.ToDictionary(static p => p.Item1, p => (HashSet<string>)[.. wide.MadeOf(p.Item2)]),
                    };

                default:
                    return null;
            }
        }
    }
}
