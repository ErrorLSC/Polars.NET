using System.Diagnostics.CodeAnalysis;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Generated;
using Microsoft.FSharp.Collections;

namespace Kaminari.Sql;

/// <summary>The Guids of rows of a .NET type, which lie as .NET keeps them, as SQL's UUIDs, whose bytes lie big end first as files have them.</summary>
internal static class Uuids
{
    /// <summary>
    /// <paramref name="table"/>, whose columns are the members of <typeparamref name="T"/>, with those that are Guids as UUIDs; the table itself where none is. (Guids inside lists and
    /// records stay bytes, which SQL hands on and compares with nothing: a row read back as the same type has them again.)
    /// </summary>
    public static ILogicalTableSource Of<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(ILogicalTableSource table)
    {
        // (Rows asked for as a supertype have no members to tell.)
        if (typeof(T) == typeof(object) || typeof(T).IsInterface || !table.Schema.Fields.Any(static f => f.DataType.Equals(LogicalTypes.Binary))) return table;
        HashSet<string> guids = [.. MemberColumns.Of<T>().Where(static m => m.Node.IsGuid).Select(static m => m.Name)];
        return Of(table, guids.Contains);
    }

    /// <summary>The same of a table whose columns of bytes are Guids where <paramref name="isGuid"/> says so of their names.</summary>
    public static ILogicalTableSource Of(ILogicalTableSource table, Func<string, bool> isGuid)
    {
        if (!table.Schema.Fields.Any(IsGuid)) return table;
        IEnumerable<Tuple<string, ScalarExpr>> columns = table.Schema.Fields.Select(f => Tuple.Create(f.Name, IsGuid(f) ? ScalarExprOps.uuidOfGuid(ScalarExpr.NewColumn(f.Name)) : ScalarExpr.NewColumn(f.Name)));
        LogicalPlan plan = LogicalPlan.NewProject(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), table.Schema), ListModule.OfSeq(columns));
        return SqlFrontend.Table(table.Name, plan, [SourceBinding.NewTable(table)]);

        bool IsGuid(LogicalField field) => field.DataType.Equals(LogicalTypes.Binary) && isGuid(field.Name);
    }
}
