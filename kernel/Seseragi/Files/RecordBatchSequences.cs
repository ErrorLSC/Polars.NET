using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace Kaminari.Seseragi.Files;

/// <summary>Sequences of record batches handed from a reader to a writer.</summary>
public static class RecordBatchSequences
{
    /// <summary>
    /// The batches, each disposed once the next one is asked for (the last at the end; the one in use also when the
    /// consumer stops early or fails): what a reader reads, released as a writer has written it. A batch holds native
    /// memory, which stays taken until the garbage collector finds it otherwise.
    /// </summary>
    /// <remarks>
    /// For consumers that are done with a batch when they ask for the next one: every writer's one-call writes, a dataset's
    /// too, and a <c>foreach</c> that keeps none. Not with <see cref="BatchOwnership.Writer"/> (the writer disposes the
    /// batches itself, and still reads them after taking the next), nor before <c>ToList</c>. The batches are not usable
    /// afterwards: leave it out for batches of your own that you read again.
    /// </remarks>
    /// <param name="batches">The batches, given over to the sequence.</param>
    /// <example><code>
    /// using CsvReader csv = CsvReader.Open("trades.csv");
    /// ParquetWriter.Write("trades.parquet", csv.Schema, csv.ReadBatches().DisposeEach());
    /// </code></example>
    public static IEnumerable<RecordBatch> DisposeEach(this IEnumerable<RecordBatch> batches)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return Each(batches);

        static IEnumerable<RecordBatch> Each(IEnumerable<RecordBatch> batches)
        {
            foreach (RecordBatch batch in batches)
                using (batch) yield return batch;
        }
    }

    /// <inheritdoc cref="DisposeEach(IEnumerable{RecordBatch})"/>
    public static IAsyncEnumerable<RecordBatch> DisposeEach(this IAsyncEnumerable<RecordBatch> batches)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return Each(batches);

        static async IAsyncEnumerable<RecordBatch> Each(IAsyncEnumerable<RecordBatch> batches, [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await foreach (RecordBatch batch in batches.WithCancellation(cancellationToken).ConfigureAwait(false))
                using (batch) yield return batch;
        }
    }
}
