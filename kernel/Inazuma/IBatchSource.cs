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
}
