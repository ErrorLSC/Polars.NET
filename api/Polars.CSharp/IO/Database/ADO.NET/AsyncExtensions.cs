using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Polars.NET.Core.Arrow;
using Polars.NET.Core.Data;
using Kaminari.Sazanami.Data.Database;
using Kaminari.Sazanami.Data.Mapping;

namespace Polars.CSharp;

/// <summary>
/// Async Polars Extensions for DbDataReader
/// </summary>
public static partial class DatabaseExtensions
{
    /// <summary>
    /// Asynchronously streams database cursor records into chunks of native Polars DataFrames.
    /// </summary>
    /// <param name="reader">The active asynchronous database data reader.</param>
    /// <param name="batchSize">Maximum number of rows per Arrow/DataFrame batch.</param>
    /// <param name="cancellationToken">Optional cooperative cancellation token.</param>
    /// <returns>An asynchronous stream of materialized DataFrame chunks.</returns>
    public static async IAsyncEnumerable<DataFrame> ReadDatabaseBatchesAsync(
        this DbDataReader reader,
        int batchSize = 50_000,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(reader);
        cancellationToken.ThrowIfCancellationRequested();

        // Directly consume the async Arrow RecordBatch stream pumped by DbToArrowStream
        await foreach (var batch in DbToArrowStream.ToArrowBatchesAsync(reader, batchSize, cancellationToken).ConfigureAwait(false))
        {
            using (batch)
            {
                if (batch.Length == 0)
                {
                    continue;
                }

                // Bridge Arrow RecordBatch directly into a native DataFrame handle via C Data Interface
                var handle = ArrowFfiBridge.ImportDataFrame(batch);
                yield return new DataFrame(handle);
            }
        }
    }

    /// <summary>
    /// Streams strongly typed rows asynchronously from DbDataReader.
    /// </summary>
    public static async IAsyncEnumerable<T> ToAsyncEnumerable<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        this DbDataReader reader,
        int batchSize = 50_000,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(reader);
        cancellationToken.ThrowIfCancellationRequested();

        await foreach (var batch in DbToArrowStream.ToArrowBatchesAsync(reader, batchSize, cancellationToken).ConfigureAwait(false))
        {
            using (batch)
            {
                if (batch.Length == 0)
                {
                    continue;
                }

                using var cursor = ArrowRowMapper<T>.CreateCursor(batch, ownsBatch: false);
                int height = cursor.Length;

                for (int i = 0; i < height; i++)
                {
                    yield return cursor.ReadRow(i);
                }
            }
        }
    }
}