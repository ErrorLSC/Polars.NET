using System.Diagnostics.CodeAnalysis;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Generated;
using Microsoft.FSharp.Collections;

namespace Kaminari;

/// <summary>
/// The names of single values. A query over rows that are one value each (<c>orders.Select(o => o.Price)</c>, a <c>DataFrame&lt;decimal&gt;</c>) knows them as its column <c>value</c>; whoever
/// reads the rows by name is told the column they come from as they are, <c>Price</c>. Values that are computed have no other name, but the keys of groups, which are then <c>key</c>.
/// </summary>
internal static class ValueNames
{
    /// <summary>The name of values that have no other.</summary>
    public const string None = "value";

    /// <summary>The name of the keys of groups that have no other.</summary>
    private const string Key = "key";

    /// <summary>The name of the values <paramref name="column"/> of a plan has.</summary>
    public static string Of(LogicalPlan plan, IReadOnlyList<SourceBinding> sources, string column)
    {
        while (true)
        {
            switch (plan)
            {
                case LogicalPlan.Scan { source: LogicalPlanSource.Slot { index: var slot } }:
                    return sources[slot] is SourceBinding.Table { source: var table } ? Of(table, column) : column;
                case LogicalPlan.Project project:
                    if (Read(project.projections, column) is not { } read) return None;
                    (plan, column) = (project.input, read);
                    continue;
                case LogicalPlan.WithColumns more:
                    if (more.columns.Any(c => c.Item1 == column))
                    {
                        if (Read(more.columns, column) is not { } from) return None;
                        column = from;
                    }
                    plan = more.input;
                    continue;
                case LogicalPlan.Join join:
                    if (Has(join.left, column)) plan = join.left;
                    else if (Has(join.right, column)) plan = join.right;
                    else return None;
                    continue;
                case LogicalPlan.GroupBy groups:
                    if (groups.aggs.Any(a => a.Item1 == column)) return None;
                    // (The keys that are columns are there under their names, those computed under one given them.)
                    ScalarExpr? key = groups.keys.FirstOrDefault(k => k is ScalarExpr.Alias { alias: var given } ? given == column : k is ScalarExpr.Column { name: var own } && own == column);
                    return (key is ScalarExpr.Alias { expr: var named } ? named : key) is ScalarExpr.Column { name: var grouped } && Of(groups.input, sources, grouped) is var name && name != None ? name : Key;
            }
            LogicalPlan? input = plan switch
            {
                LogicalPlan.Filter p => p.input,
                LogicalPlan.Sort p => p.input,
                LogicalPlan.Limit p => p.input,
                LogicalPlan.Distinct p => p.input,
                LogicalPlan.Reverse p => p.input,
                LogicalPlan.SkipLast p => p.input,
                LogicalPlan.Shared p => p.input,
                _ => null,
            };
            if (input is null) return None;
            plan = input;
        }

        static bool Has(LogicalPlan plan, string column) => IrOps.InferSchema(plan).Fields.Any(f => f.Name == column);
    }

    /// <summary>The name of the values <paramref name="column"/> of a table has.</summary>
    public static string Of(ILogicalTableSource table, string column) => table switch
    {
        IBatchSource { ValueName: { } name } => name,
        PlannedTable planned => Of(planned.Plan, planned.Sources, column),
        _ => column,
    };

    /// <summary>What <paramref name="made"/> makes of a table of rows of <typeparamref name="T"/>, with the column of rows that are one value each under its name.</summary>
    public static ILogicalTableSource Named<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(ILogicalTableSource table, Func<ILogicalTableSource, ILogicalTableSource> made)
    {
        ILogicalTableSource given = made(table);
        // (Rows asked for as a supertype have no members to tell.)
        if (typeof(T) == typeof(object) || typeof(T).IsInterface || table.Schema.Fields is not [{ Name: var column }] || RowLayout.Members(typeof(T)) is not null || Of(table, column) is var name && name == column) return given;
        LogicalPlan plan = LogicalPlan.NewProject(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), given.Schema), ListModule.OfArray([Tuple.Create(name, ScalarExpr.NewColumn(column))]));
        return SqlFrontend.Table(given.Name, plan, [SourceBinding.NewTable(given)]);
    }

    // The column a projection gives as it is, or as another type; null: it computes.
    private static string? Read(IEnumerable<Tuple<string, ScalarExpr>> projections, string column) => projections.First(p => p.Item1 == column).Item2 switch
    {
        ScalarExpr.Column read => read.name,
        ScalarExpr.Cast { expr: ScalarExpr.Column read } => read.name,
        _ => null,
    };
}
