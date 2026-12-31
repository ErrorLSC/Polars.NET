using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Kaminari.Linq;
using Kaminari.Tests;

/// <summary>
/// The LINQ queries of Kaminari.Tests (which compares them with LINQ to Objects) and what each gives, as text: the app runs them under Native AOT, its tests under the
/// JIT, and both must write the same.
/// </summary>
internal static class ShapeRuns
{
    /// <summary>Each shape's name and what it gives: its rows, its refusal, or its failure.</summary>
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicProperties, typeof(KeyValuePair<,>))] // (printed by reflection)
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicProperties, typeof(Line))]
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicProperties, "Kaminari.Tests.Shapes.Orderer", "Kaminari.Aot.App")]
    public static IEnumerable<(string Name, string Text)> All() =>
    [
        .. Shapes.All.Concat(Shapes.Values).Select(static s => (s.Name, Run(() => s.Query(Rows.Orders.AsQuery(), Rows.Customers.AsQuery()), s.Ordered))),
        .. Shapes.Lists.Select(static s => (s.Name, Run(() => s.Query(Rows.Baskets.AsQuery()), s.Ordered))),
        .. UserMethods.Queries.Concat(UserMethods.OfGeneratedCode).Select(static s => ($"method: {s.Name}", Run(() => s.Query(UserMethods.Items.AsQuery()), true))),
        .. SqlFunctions.Queries.Select(static s => ($"function: {s.Name}", Run(() => SqlFunctions.Run(s.Text), true))),
        .. Scans.Queries.Select(static s => ($"scan: {s.Name}", Run(() => s.Query(UserMethods.Items.AsQuery()), true))),
        .. Folds.Queries.Select(static f => ($"fold: {f.Name}", Run(() => f.Query(UserMethods.Items.AsQuery()), true))),
        .. Scans.Queries.Where(static s => s.Sql is not null).Select(static s => ($"scan in SQL: {s.Name}", Run(() => Scans.Run(s.Sql!), true))),
    ];

    /// <summary>The same by LINQ to Objects.</summary>
    public static IEnumerable<(string Name, string Text)> OfObjects() =>
    [
        .. Shapes.All.Concat(Shapes.Values).Select(static s => (s.Name, Run(() => s.Query(Rows.Orders.AsQueryable(), Rows.Customers.AsQueryable()), s.Ordered))),
        .. Shapes.Lists.Select(static s => (s.Name, Run(() => s.Query(Rows.Baskets.AsQueryable()), s.Ordered))),
        .. UserMethods.Queries.Concat(UserMethods.OfGeneratedCode).Select(static s => ($"method: {s.Name}", Run(() => s.Query(UserMethods.Items.AsQueryable()), true))),
        .. SqlFunctions.Queries.Select(static s => ($"function: {s.Name}", Run(s.Expected, true))),
        .. Scans.Queries.Select(static s => ($"scan: {s.Name}", Run(s.Expected, true))),
        .. Folds.Queries.Select(static f => ($"fold: {f.Name}", Run(() => f.Query(UserMethods.Items.AsQueryable()), true))),
        .. Scans.Queries.Where(static s => s.Sql is not null).Select(static s => ($"scan in SQL: {s.Name}", Run(() => Scans.InSql(s.Expected()), true))),
    ];

    private static string Run(Func<object?> query, bool ordered)
    {
        try
        {
            return string.Join(" | ", ShapeText.Of(query(), ordered)).ReplaceLineEndings(" ");
        }
        // (Refused for its parts: what follows them names the compiler's own types.)
        catch (NotSupportedException e) when (e.GetType().Name == "QueryRefusedException")
        {
            return "REFUSED";
        }
        catch (Exception e)
        {
            return $"FAILED {e.GetType().Name}: {e.Message.ReplaceLineEndings(" ")}";
        }
    }
}
