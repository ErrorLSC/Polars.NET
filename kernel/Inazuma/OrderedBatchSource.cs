using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma;

/// <summary>
/// A table whose rows come in an order its user says they do, in place of any the table says itself: it is trusted, as <see cref="DeclaredOrder.Trust"/> is. Whatever else is
/// asked is the table's to answer.
/// </summary>
/// <param name="table">The table.</param>
/// <param name="order">The columns its rows are sorted by, the first key first.</param>
internal sealed class OrderedBatchSource(IBatchSource table, FSharpList<ColumnOrder> order) : INarrowDecimals, ISourceStatistics, IColumnStatisticsSource, ISourceOrdering
{
    public FSharpList<ColumnOrder> RowOrder => order;

    public string Name => table.Name;

    public string Kind => table.Kind;

    public IEnumerable<(string Heading, string Plan)> Plans => table.Plans;

    public LogicalSchema Schema => table.Schema;

    public FSharpOption<long>? EstimatedRows => (table as ISourceStatistics)?.EstimatedRows;

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => (table as IColumnStatisticsSource)?.TryGetColumnStatistics(column);

    public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) => (table as IColumnStatisticsSource)?.TryGetColumnRange(column);

    public bool Filters(ScalarExpr filter) => table.Filters(filter);

    public bool ReadsFields => table.ReadsFields;

    public bool GivesNarrow(int column) => table is INarrowDecimals narrow && narrow.GivesNarrow(column);

    public bool ReadsFromEnd => table.ReadsFromEnd;

    public long Skips(long rows, bool fromEnd) => table.Skips(rows, fromEnd);

    public long? ExactRows => table.ExactRows;

    public IDisposable? Hold() => table.Hold();

    public string? ValueName => table.ValueName;

    public IBatchStream Open(IReadOnlyList<int> columns) => table.Open(columns);

    // (An order the table says itself is not the one leaned on: it has nothing to check.)
    public IBatchStream Open(SourceRead read) => table.Open(read with { InOrder = false });
}
