using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Kaminari.Sazanami.Data.Database;

public static class DataReaderExtensions
{
    /// <summary>
    /// The Arrow schema of the reader's columns, from each column's name and .NET type (<see cref="IDataRecord.GetName"/>, <see cref="IDataRecord.GetFieldType"/>).
    /// </summary>
    public static Schema GetArrowSchema(this IDataReader reader)
        => ArrowTypeResolver.GetSchemaFromDataReader(reader);

    /// <summary>
    /// Convert IDataReader to Arrow RecordBatch Stream
    /// </summary>
    public static IEnumerable<RecordBatch> ToArrowBatches(this IDataReader reader, int batchSize = 50_000)
        => DbToArrowStream.ToArrowBatches(reader, batchSize);
    /// <summary>
    /// Asynchronously streams database cursor records in chunks of Apache Arrow RecordBatches.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IAsyncEnumerable<RecordBatch> ToArrowBatchesAsync(
        this DbDataReader reader,
        int batchSize = 50_000,
        CancellationToken cancellationToken = default)
        => DbToArrowStream.ToArrowBatchesAsync(reader, batchSize, cancellationToken);

}
