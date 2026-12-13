using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace Kaminari.Sazanami.Data.Database;
public static class DbToArrowStream
{
    /// <summary>
    /// High-Performance: IDataReader -> Arrow RecordBatch Stream
    /// Zero-Boxing on Hot Paths.
    /// </summary>
    public static IEnumerable<RecordBatch> ToArrowBatches(IDataReader reader, int batchSize = 50_000)
    {
        foreach (RecordBatch batch in DatabaseRows.Open(reader).Batches(batchSize)) yield return batch;
    }

    /// <summary>
    /// High-Performance Async: DbDataReader -> Arrow RecordBatch Stream.
    /// Fully reuses the ColumnBuilder system; zero boxing on hot paths with strictly bounded O(batch) memory.
    /// </summary>
    public static async IAsyncEnumerable<RecordBatch> ToArrowBatchesAsync(
        DbDataReader reader,
        int batchSize = 50_000,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(reader);
        cancellationToken.ThrowIfCancellationRequested();

        DatabaseRows rows = await DatabaseRows.OpenAsync(reader, cancellationToken).ConfigureAwait(false);
        await foreach (RecordBatch batch in rows.BatchesAsync(batchSize, cancellationToken).ConfigureAwait(false)) yield return batch;
    }
}
