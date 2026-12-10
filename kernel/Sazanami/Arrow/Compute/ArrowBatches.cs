using Apache.Arrow;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>Record batches cut without copying.</summary>
public static class ArrowBatches
{
    /// <summary>
    /// The first <paramref name="rows"/> rows of <paramref name="batch"/>, over its memory (no copy): the cut takes the
    /// batch's buffers over (disposing it releases them all), so the batch itself is no longer disposed. A batch of no
    /// more rows comes back as it is.
    /// </summary>
    public static RecordBatch Head(RecordBatch batch, int rows)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(rows);
        return rows >= batch.Length ? batch : new RecordBatch(batch.Schema, [.. batch.Arrays.Select(a => ArrowArrayFactory.Slice(a, 0, rows))], rows);
    }
}
