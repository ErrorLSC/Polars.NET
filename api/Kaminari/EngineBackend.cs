using System.Collections;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Marshalling;
using Microsoft.FSharp.Core;

namespace Kaminari;

/// <summary>
/// The managed engine as the query compiler sees it. What the engine does not run is still written into the plan as what
/// it is (a pattern, a date's text), never as a function of the client's: the engine then refuses the plan naming that part.
/// </summary>
internal sealed class EngineBackend : IQueryBackend
{
    public static readonly EngineBackend Instance = new();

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

    public bool IsEngineType(Type declaring) => ClrTypeHelper.AreOfOneAssembly(declaring, typeof(EngineBackend));

    /// <summary>
    /// A query that is a table as it is (no step yet) is that table, and a collection in memory is a table of its rows, of the
    /// types its members have: not enumerated here, but as a run reads it, like the rows a query is made over. So is a
    /// queryable of another provider (<c>list.AsQueryable()</c>, with the steps it has), which is an enumerable to this one.
    /// A query of this facade with steps is the compiler's to take in as the plan it is.
    /// </summary>
    public FSharpOption<ILogicalTableSource>? TryBindExternalSource(object value) => value switch
    {
        IRootQuery { Root: { } table } => FSharpOption<ILogicalTableSource>.Some(table),
        IRootQuery => null,
        IEnumerable rows when RowsSource.RowType(value) is { } rowType => FSharpOption<ILogicalTableSource>.Some(RowsSource.Of(rows, rowType)),
        _ => null,
    };

    public Exception CreatePushdownFailure(string stage, string expressionText, string unsupportedFeature) =>
        Refusals.Client($"{unsupportedFeature} ({stage}: {expressionText})");
}

/// <summary>A query of this facade.</summary>
internal interface IRootQuery
{
    /// <summary>The table it reads, where it is that table with no step; else null.</summary>
    ILogicalTableSource? Root { get; }
}
