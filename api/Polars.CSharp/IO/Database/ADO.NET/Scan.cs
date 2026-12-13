using System.Data;
using Apache.Arrow;
using Polars.NET.Core;
using Polars.NET.Core.Arrow;
using Polars.NET.Core.Data;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Database;

namespace Polars.CSharp;

/// <summary>
/// Represents a lazily evaluated DataFrame.
/// Until the query is executed, operations are just recorded in a query plan.
/// Once executed, the data is materialized in memory.
/// </summary>
public partial class LazyFrame : IDisposable
{
    /// <summary>
    /// A lazy scan of an open <see cref="IDataReader"/>. A reader is read once: the first run of the query reads it (a
    /// run that counts the rows first, as <c>Tail</c> does, reads it once too), a later run fails with an error saying
    /// so. To run the query again, scan a factory that opens a new reader (<see cref="ScanDatabase(Func{IDataReader}, int)"/>).
    /// </summary>
    /// <param name="reader">The open reader (left open).</param>
    /// <param name="batchSize">Rows per Arrow batch.</param>
    public static LazyFrame ScanDatabase(IDataReader reader, int batchSize = 50_000)
    {
        DatabaseRows rows = DatabaseRows.Open(reader);
        return new LazyFrame(ArrowStreamInterop.ScanStreamOnce(() => rows.Batches(batchSize).Prefetch(), rows.Schema));
    }
    /// <summary>
    /// Create a LazyFrame from a database query using a reader factory.
    /// <para>
    /// <b>Recommended:</b> This is the preferred method for interacting with databases in a Lazy context.
    /// </para>
    /// <para>
    /// It accepts a factory function that creates a NEW <see cref="IDataReader"/> on demand.
    /// This allows Polars to:
    /// <list type="bullet">
    /// <item>Inspect the schema upfront (using a probe reader).</item>
    /// <item>Re-execute the query if the execution plan requires multiple passes.</item>
    /// <item>Allow you to call <see cref="Collect"/> multiple times on the same LazyFrame.</item>
    /// </list>
    /// </para>
    /// </summary>
    /// <param name="readerFactory">A function that returns a new, open <see cref="IDataReader"/> instance each time it is called.</param>
    /// <param name="batchSize">The size of the Arrow record batch (rows). Larger values reduce overhead.</param>
    /// <returns>A new LazyFrame linked to the database stream.</returns>
    /// <example>
    /// <code>
    /// // Define a factory that returns a new Reader for the query
    /// Func&lt;IDataReader&gt; factory = () =>
    /// {
    ///     var cmd = connection.CreateCommand();
    ///     cmd.CommandText = """
    ///         SELECT name, score
    ///         FROM User
    ///         WHERE score > $min_score OR score IS NULL
    ///     """;
    ///     cmd.Parameters.AddWithValue("$min_score", 60.0);
    ///     return cmd.ExecuteReader();
    /// };
    /// 
    /// // Scan and apply transformations lazily
    /// var lf = LazyFrame.ScanDatabase(factory);
    /// 
    /// var result = lf
    ///     .WithColumns(
    ///         Col("score").FillNull(0.0).Alias("clean_score")
    ///     )
    ///     .Collect();
    ///     
    /// result.Show();
    /// /* Output:
    /// shape: (3, 3)
    /// ┌─────────┬───────┬─────────────┐
    /// │ name    ┆ score ┆ clean_score │
    /// │ ---     ┆ ---   ┆ ---         │
    /// │ str     ┆ f64   ┆ f64         │
    /// ╞═════════╪═══════╪═════════════╡
    /// │ Alice   ┆ 99.5  ┆ 99.5        │
    /// │ Bob     ┆ 85.0  ┆ 85.0        │
    /// │ Charlie ┆ null  ┆ 0.0         │
    /// └─────────┴───────┴─────────────┘
    /// */
    /// </code>
    /// </example>
    public static LazyFrame ScanDatabase(Func<IDataReader> readerFactory, int batchSize = 50_000)
    {
        Schema schema;
        // Probe schema
        using (var probe = readerFactory())
        {
            schema = DatabaseRows.Open(probe).Schema;
        }

        // Replayable stream
        IEnumerable<RecordBatch> StreamFactory()
        {
            using var reader = readerFactory();
            // Get stream
            var stream = DatabaseRows.Open(reader, schema).Batches(batchSize);

            stream = stream.Prefetch();

            foreach (var batch in stream)
                yield return batch;
        }

        var handle = ArrowStreamInterop.ScanStream(
            () => EnsureStreamSafety(StreamFactory()),
            schema
        );
        return new LazyFrame(handle);
    }
    /// <summary>
    /// [Buffered] Create a LazyFrame from an existing DataReader.
    /// <para><b>Note:</b> This consumes the reader IMMEDIATELY into a temporary Arrow IPC file in Polars's
    /// temporary directory (<c>POLARS_TEMP_DIR</c>). The file has no name in the directory and is removed when the
    /// last frame that scans it is released.</para>
    /// </summary>
    public static LazyFrame ScanDatabaseBuffered(IDataReader reader, int batchSize = 50_000)
    {
        // A DataReader cannot be reset, so it is read now.
        DatabaseRows rows = DatabaseRows.Open(reader);
        var handle = ArrowStreamInterop.ScanStreamBuffered(
            () => EnsureStreamSafety(rows.Batches(batchSize).Prefetch()), rows.Schema);
        return new LazyFrame(handle);
    }

}