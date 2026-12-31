using System.Diagnostics.CodeAnalysis;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Generated;
using Microsoft.FSharp.Collections;

namespace Kaminari.Sql;

/// <summary>The Guids of rows of a .NET type, which lie as .NET keeps them, as SQL's UUIDs, whose bytes lie big end first as files have them.</summary>
internal static class Uuids
{
    /// <summary>
    /// <paramref name="table"/>, whose columns are the members of <typeparamref name="T"/>, with their Guids as UUIDs, those inside lists, records and dictionaries too; the table itself
    /// where there is none.
    /// </summary>
    public static ILogicalTableSource Of<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(ILogicalTableSource table)
    {
        // (Rows asked for as a supertype have no members to tell.)
        if (typeof(T) == typeof(object) || typeof(T).IsInterface || !table.Schema.Fields.Any(static f => f.DataType.Equals(LogicalTypes.Binary) || LogicalTypes.tryArrow(f.DataType)?.Value is NestedType)) return table;
        return Of(table, MemberColumns.Of<T>().ToDictionary(static m => m.Name, static m => m.Node));
    }

    /// <summary>The same of columns whose layout is known.</summary>
    public static ILogicalTableSource Of(ILogicalTableSource table, IReadOnlyDictionary<string, RowNode> members)
    {
        bool any = false;
        Tuple<string, ScalarExpr>[] columns = [.. table.Schema.Fields.Select(f => Tuple.Create(f.Name, Turned(f)))];
        if (!any) return table;
        LogicalPlan plan = LogicalPlan.NewProject(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), table.Schema), ListModule.OfSeq(columns));
        return SqlFrontend.Table(table.Name, plan, [SourceBinding.NewTable(table)]);

        ScalarExpr Turned(LogicalField field)
        {
            ScalarExpr column = ScalarExpr.NewColumn(field.Name);
            if (!members.TryGetValue(field.Name, out RowNode? node) || SqlUuids.ofGuids(node, field.DataType, column) is not { IsValueSome: true, Value.Item1: var turned }) return column;
            any = true;
            return turned;
        }
    }
}
