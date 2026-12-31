using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

/// <summary>
/// SQL texts compiled to optimized plans, written as text: the app does it under Native AOT, its tests under the JIT, and
/// both must write the same. The tables are TPC-DS's, by their schemas alone (tpcds-tables.tsv).
/// </summary>
internal static class SqlPlans
{
    /// <summary>Texts the frontend refuses, each for another reason: their messages are compared too.</summary>
    private static readonly string[] Refused =
    [
        "SELECT",
        "SELECT ss_nothing FROM store_sales",
        "SELECT * FROM store_sale",
        "SELECT ss_item_sk FROM store_sales UNION SELECT i_item_sk, i_brand FROM item",
        "SELECT ss_item_sk FROM store_sales INTERSECT ALL SELECT i_item_sk, i_brand FROM item",
        "SELECT sum(i_brand) FROM item",
        "SELECT i_brand + 1 FROM item",
        "SELECT (SELECT i_item_sk, i_brand FROM item) FROM store",
        "SELECT CAST(i_brand AS DECIMAL(50, 2)) FROM item",
    ];

    /// <summary>The plan of each *.sql file of <paramref name="queries"/> and each refusal, by name.</summary>
    public static IEnumerable<(string Name, string Text)> All(string tables, string queries)
    {
        ISqlCatalog catalog = Catalog(tables);
        foreach (string file in Directory.GetFiles(queries, "*.sql").Order(StringComparer.Ordinal))
            yield return (Path.GetFileNameWithoutExtension(file), Plan(catalog, File.ReadAllText(file)));
        foreach (var (i, text) in Refused.Index()) yield return ($"refused{i}", Refusal(catalog, text));
    }

    private static string Plan(ISqlCatalog catalog, string text)
    {
        var (plan, _, _) = SqlFrontend.Plan(catalog, Backend.Instance, text);
        return IrOps.Format(plan);
    }

    private static string Refusal(ISqlCatalog catalog, string text)
    {
        try
        {
            return "NOT REFUSED: " + Plan(catalog, text);
        }
        catch (SqlException e)
        {
            return e.Message;
        }
    }

    private static SqlCatalog Catalog(string tables)
    {
        SqlCatalog catalog = new();
        foreach (string line in File.ReadLines(tables))
        {
            string[] parts = line.Split('\t');
            var fields = parts[1].Split(' ').Select(static c => c.Split(':')).Select(static c => new LogicalField(c[0], LogicalType.NewArrow(TypeOf(c[1])), true));
            catalog.Register(parts[0], new Table(parts[0], new LogicalSchema(ListModule.OfSeq(fields))));
        }
        return catalog;
    }

    private static IArrowType TypeOf(string name) => name switch
    {
        "int64" => Int64Type.Default,
        "int32" => Int32Type.Default,
        "date" => Date32Type.Default,
        "string" => StringType.Default,
        _ when name.Split('(', ',', ')') is ["decimal", var precision, var scale, ""] => new Decimal128Type(int.Parse(precision), int.Parse(scale)),
        _ => throw new ArgumentException($"No type '{name}'."),
    };

    private sealed record Table(string Name, LogicalSchema Schema) : ILogicalTableSource;

    /// <summary>An engine that can do everything: what is compiled is what the frontend and the optimizer make of the text.</summary>
    internal sealed class Backend : IQueryBackend
    {
        public static readonly Backend Instance = new();
        public bool SupportsAssertions => true;
        public bool RunsWindowFrames => true;
        public bool ChecksSourceOrder => true;
        public bool CountsDistinctByGrouping => true;
        public bool IsRegexPatternSupported(string pattern) => true;
        public bool IsDateTextSupported(string format, string culture) => true;
        public bool SharesRepeatedSubplanItself(LogicalPlan subplan) => false;
        public bool RepeatsSubplans => true;
        public bool GroupsFasterByNumbers => true;
        public bool HasEnumType => false;
        public bool CallsBack => false;
        public bool IsEngineType(Type declaring) => false;
        public FSharpOption<ILogicalTableSource>? TryBindExternalSource(object value) => null;
        public Exception CreatePushdownFailure(string stage, string expressionText, string unsupportedFeature) => new NotSupportedException(unsupportedFeature);
    }
}
