using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Microsoft.FSharp.Collections;
using Polars.CSharp;
using Polars.NET.Core.Linq.Backend;
using Polars.Tpcds.Tests;

namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>
/// The SQL frontend translates DuckDB's 99 TPC-DS texts to IR plans over the TPC-DS tables (their Parquet schemas),
/// subqueries replaced by joins.
/// </summary>
[Trait("Category", "Sql")]
public class TpcdsSqlTranslateTests
{
    static readonly Lazy<ISqlCatalog> Catalog = new(() =>
    {
        var catalog = new SqlCatalog();
        foreach (var path in Directory.GetFiles(TpcdsData.DataDir, "*.parquet"))
            catalog.Register(Path.GetFileNameWithoutExtension(path), PolarsTableSources.OfLazyFrame(LazyFrame.ScanParquet(path).Handle));
        return catalog;
    });

    [Theory]
    [MemberData(nameof(TpcdsSqlParseTests.Queries), MemberType = typeof(TpcdsSqlParseTests))]
    public void Query_translates_to_an_IR_plan(int n)
    {
        var plan = SqlQueries.translate(Catalog.Value, true, false, TpcdsSqlParseTests.Text(n));
        Assert.NotEmpty(plan.Columns);
    }

    /// An engine fixes every type before it runs: no column and no expression of an optimized plan is left without one.
    [Theory]
    [MemberData(nameof(TpcdsSqlParseTests.Queries), MemberType = typeof(TpcdsSqlParseTests))]
    public void Every_value_of_the_plan_has_a_type(int n)
    {
        var (plan, _) = PolarsSql.Plan(Catalog.Value, TpcdsSqlParseTests.Text(n));
        List<string> unknown = [];
        HashSet<LogicalPlan> seen = new(ReferenceEqualityComparer.Instance);
        Visit(plan);
        Assert.Empty(unknown);

        void Visit(LogicalPlan node)
        {
            if (!seen.Add(node)) return;
            var inputs = LogicalPlanOps.getInputs(node);
            LogicalSchema schema = new(ListModule.OfSeq(inputs.SelectMany(i => SchemaInference.inferPlanSchema(i).Fields)));
            foreach (var expression in LogicalPlanOps.expressionsOf(node)) Check(schema, expression);
            unknown.AddRange(SchemaInference.inferPlanSchema(node).Fields.Where(f => f.DataType.IsUnknown).Select(f => f.Name));
            foreach (var input in inputs) Visit(input);
        }

        void Check(LogicalSchema schema, ScalarExpr expression)
        {
            if (SchemaInference.inferScalarType(schema, expression).IsUnknown) unknown.Add(LogicalPlanOps.formatScalar(expression));
            foreach (var child in ScalarExprOps.children(expression)) Check(schema, child);
        }
    }
}
