using Apache.Arrow;

namespace Kaminari.Inazuma;

/// <summary>A run of a query that keeps the memory of the tables it reads (<see cref="IBatchSource.Hold"/>) until it is disposed: it may open one long after it began.</summary>
internal sealed class HeldTables(IBatchStream rows, List<IDisposable> held) : IBatchStream
{
    /// <summary>The run <paramref name="start"/> gives, with the tables that have something to keep held from before it; the run alone where none has.</summary>
    public static IBatchStream During(IBatchSource[] tables, Func<IBatchStream> start)
    {
        List<IDisposable>? held = null;
        try
        {
            foreach (IBatchSource table in tables)
            {
                if (table.Hold() is { } one) (held ??= []).Add(one);
            }
            return held is null ? start() : new HeldTables(start(), held);
        }
        catch
        {
            held?.ForEach(static one => one.Dispose());
            throw;
        }
    }

    public Schema Schema => rows.Schema;

    public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => rows.ReadNextRecordBatchAsync(cancellationToken)!;

    public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => rows.ReadNextRecordBatch(cancellationToken);

    public void Dispose()
    {
        try
        {
            rows.Dispose();
        }
        finally
        {
            foreach (IDisposable one in held) one.Dispose();
            held.Clear();
        }
    }
}
