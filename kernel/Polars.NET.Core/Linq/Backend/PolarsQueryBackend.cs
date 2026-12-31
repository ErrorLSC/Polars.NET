using System.Reflection;
using Kaminari.Samidare;
using Kaminari.Samidare.Config;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Core;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Linq.Backend;

/// <summary>Polars implementation of the backend services consumed by the LINQ frontend during IR construction.</summary>
internal sealed class PolarsQueryBackend : IQueryBackend
{
    private PolarsQueryBackend()
    {
    }

    public static readonly IQueryBackend Instance = new PolarsQueryBackend();

    public Exception CreatePushdownFailure(string stage, string expressionText, string unsupportedFeature) =>
        new PolarsPushdownException(stage, expressionText, unsupportedFeature);

    public bool IsRegexPatternSupported(string pattern) => PolarsWrapper.RegexIsValid(pattern);

    public bool IsDateTextSupported(string format, string culture) => PolarsDateText.TryStrftime(format, culture) is not null;

    // Every check (AssertCount, CheckedNarrow, ...) is a native kernel: no managed callback, so DisallowUdfPushdown
    // leaves them in the engine too.
    public bool SupportsAssertions => true;

    // Windows order by one direction and hold cumulative functions, ranks of values and frames by an index alone.
    public bool RunsWindowFrames => false;

    // A frame's rows are read by Polars: nothing here could check an order as they are.
    public bool ChecksSourceOrder => false;

    public bool CountsDistinctByGrouping => false;

    // A row-indexed query read twice is how a correlated EXISTS is decorrelated: one selective outer query, whose
    // filters do the work. Polars finds this repeat itself and still pushes the filters into the scans, which it does
    // not do beneath an explicit cache.
    public bool SharesRepeatedSubplanItself(LogicalPlan subplan) => subplan is LogicalPlan.WithRowIndex;
    public bool RepeatsSubplans => false;
    public bool GroupsFasterByNumbers => false;

    public bool HasEnumType => true;
    public bool CallsBack => true;

    public bool IsEngineType(Type declaring) =>
        declaring.Assembly == typeof(PolarsPushdownException).Assembly
        || declaring.Assembly.GetName().Name is "Polars.CSharp" or "Polars.FSharp";

    public FSharpOption<ILogicalTableSource>? TryBindExternalSource(object value) =>
        PolarsObjectConverter.TryBindExternalSource(value).ToOption();
}
