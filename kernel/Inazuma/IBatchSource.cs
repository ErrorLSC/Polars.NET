using Kaminari.Samidare.IR;

namespace Kaminari.Inazuma;

/// <summary>A table the engine reads: a source of Arrow record batches, opened once per run of a query.</summary>
internal interface IBatchSource : ILogicalTableSource
{
    /// <summary>
    /// The rows, in order, as batches of the columns <paramref name="columns"/> alone (ordinals in the source's schema,
    /// in this order; possibly none, the batches then giving only their lengths). The caller disposes the batches and
    /// the stream, a batch perhaps after others were read and the stream was closed.
    /// </summary>
    IBatchStream Open(IReadOnlyList<int> columns);

    /// <summary>The same, of the rows a filter keeps: a source that applies none gives all.</summary>
    IBatchStream Open(SourceRead read) => Open(read.Columns);

    /// <summary>
    /// Whether <see cref="Open(SourceRead)"/> with this filter, over the source's columns, gives the rows alone for which it is true: nobody
    /// else then looks at it. Asked for each part of a filter, and again as a query runs, for what it learned of the keys it looks for.
    /// </summary>
    bool Filters(ScalarExpr filter) => false;
}

/// <summary>What a run reads of a source.</summary>
/// <param name="Columns">The columns, as in <see cref="IBatchSource.Open(IReadOnlyList{int})"/>.</param>
/// <param name="Filter">Which rows are asked for: only parts <see cref="IBatchSource.Filters"/> said yes to; null for all.</param>
/// <param name="Threads">The threads the query runs on.</param>
internal sealed record SourceRead(IReadOnlyList<int> Columns, ScalarExpr? Filter = null, int Threads = 1)
{
    /// <summary>Tests of the rows needed that a source may apply too, each over columns of its own by name.</summary>
    public IReadOnlyList<Kaminari.Sazanami.Filters.IRowTest> Tests { get; init; } = [];
}
