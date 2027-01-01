using System.Globalization;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

/// <summary>What binding a plan found of its tables, for a text of the plan: which columns are read of each, and by which filter.</summary>
internal sealed class PlanReads(IReadOnlyList<SourceBinding> sources) : IPlanReads
{
    /// <summary>The plan that was bound, each scan and filter an object of its own.</summary>
    public LogicalPlan? Plan { get; set; }

    /// <summary>The pipeline that reads each scan; none for one nobody reads.</summary>
    public Dictionary<LogicalPlan, Pipeline> Pipelines { get; } = new(ReferenceEqualityComparer.Instance);

    /// <summary>What is left of each filter for the engine; null: nothing.</summary>
    public Dictionary<LogicalPlan, ScalarExpr?> Left { get; } = new(ReferenceEqualityComparer.Instance);

    /// <summary>The plan as text.</summary>
    /// <param name="above">What the plan is of; null: itself.</param>
    public string Text(string? above) => Depth.guarded(FuncConvert.FromFunc(() =>
    {
        using IDisposable schemas = SqlFrontend.EnterSchemaCache();
        return PlanText.format(above, Plan!, this);
    }));

    FSharpOption<ScalarExpr>? IPlanReads.Left(LogicalPlan filter, ScalarExpr predicate) =>
        !Left.TryGetValue(filter, out ScalarExpr? left) ? predicate : left is null ? null : FSharpOption<ScalarExpr>.Some(left);

    ScanText? IPlanReads.Scan(LogicalPlan scan)
    {
        if (scan is not LogicalPlan.Scan { source: LogicalPlanSource.Slot { index: var slot } } || (uint)slot >= (uint)sources.Count || sources[slot] is not SourceBinding.Table { source: var table }) return null;
        Pipeline? reader = Pipelines.GetValueOrDefault(scan);
        string[]? columns = reader is null ? null : [.. reader.Columns.Where(static c => c.Ordinal != SourceColumn.RowNumber && c.Name is not ['\0', ..]).SelectMany(static c => c.Fields?.Select(path => $"{c.Name}.{string.Join('.', path)}") ?? [c.Name])];
        string how = string.Join(", ", ((string?[])[(table as IBatchSource)?.Kind ?? "numbers", RowsOf(table), reader?.InOrder == true ? "in its order" : null, reader?.FromEnd == true ? "from its end" : null]).Where(static s => !string.IsNullOrEmpty(s)));
        return new(table.Name, $"{table.Name} ({how})", columns, reader?.Filter is { } filter ? FSharpOption<ScalarExpr>.Some(filter) : null, [.. (table as IBatchSource)?.Plans ?? []]);
    }

    private static string? RowsOf(ILogicalTableSource table)
    {
        if (table is IBatchSource { ExactRows: { } exact }) return Of(exact, "");
        return table is ISourceStatistics { EstimatedRows: { } rows } && OptionModule.IsSome(rows) ? Of(rows.Value, table is SeriesSource ? "" : "~") : null;

        static string Of(long rows, string about) => about + rows.ToString(CultureInfo.InvariantCulture) + (rows == 1 ? " row" : " rows");
    }
}
