using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;

namespace Kaminari.Seseragi.Files;

/// <summary>A dataset's reader of record batches, as a typed reader reads through it.</summary>
internal interface IDatasetBatchReader : IDisposable, IAsyncDisposable
{
    /// <summary>The batches' schema.</summary>
    Schema Schema { get; }

    /// <summary>Whether the batches are exactly the rows the options' filter keeps.</summary>
    bool FiltersExactly { get; }

    /// <summary>The batches, file after file.</summary>
    IEnumerable<RecordBatch> ReadBatches();

    /// <inheritdoc cref="ReadBatches"/>
    IAsyncEnumerable<RecordBatch> ReadBatchesAsync(CancellationToken cancellationToken = default);
}

/// <summary>
/// The rows of a dataset as <typeparamref name="T"/>, whatever the files' format: each format's typed dataset reader is
/// one (<c>ParquetDatasetReader&lt;T&gt;</c>, <c>CsvDatasetReader&lt;T&gt;</c>, …, made by its dataset's
/// <c>OpenReader&lt;T&gt;</c>), reading file after file through that format's dataset reader. A <c>where</c> predicate is
/// translated by the query compiler and pushed into the read: conjuncts over partition members decide which files are
/// read, the others filter each file's rows as the reader can; those it cannot translate, or that the reader cannot
/// evaluate exactly, are evaluated on the rows as the compiler's client evaluation policy allows. Batches are turned into
/// rows on several threads at once, the rows delivered in order.
/// </summary>
/// <typeparam name="T">The rows' type.</typeparam>
public abstract class DatasetRowReader<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : IDisposable, IAsyncDisposable
{
    private readonly IDatasetBatchReader _batches;
    private readonly TypedRows<T> _rows;

    /// <param name="batches">The format's dataset reader, opened with the plan's options.</param>
    /// <param name="plan">The rows' plan.</param>
    /// <param name="threads">The threads that turn batches into rows.</param>
    private protected DatasetRowReader(IDatasetBatchReader batches, TypedPlan<T> plan, int threads)
    {
        _batches = batches;
        FiltersExactly = plan.Exact ?? batches.FiltersExactly;
        _rows = new TypedRows<T>(batches.ReadBatches, batches.ReadBatchesAsync, plan.Client, plan.ClientMaxRows, threads);
    }

    /// <summary>
    /// Whether the rows are exactly those the predicate and the options' filter keep: the predicate is always applied
    /// whole (on the rows where the reader cannot); with a predicate the options' filter is applied to the rows too,
    /// exactly unless a conjunct of it cannot be evaluated by the reader; without one, as the dataset reader tells. The
    /// options' row limit counts the rows delivered.
    /// </summary>
    public bool FiltersExactly { get; }

    /// <summary>The batches' schema: the columns read for the members of <typeparamref name="T"/>.</summary>
    public Schema Schema => _batches.Schema;

    /// <summary>
    /// Reads the rows, batch by batch (each batch's memory freed once its rows are made). With the read options'
    /// degree of parallelism above 1, up to that many batches are turned into rows at once on the thread pool, ahead of
    /// the consumer (the predicate's conjuncts evaluated on the rows run there too); the rows still come in the files'
    /// order, and a failure surfaces after the rows before it, as on one thread.
    /// </summary>
    public IEnumerable<T> ReadRows() => _rows.ReadRows();

    /// <inheritdoc cref="ReadRows"/>
    public IAsyncEnumerable<T> ReadRowsAsync(CancellationToken cancellationToken = default) => _rows.ReadRowsAsync(cancellationToken);

    /// <summary>All the rows in a list (each dataset's <c>ReadList&lt;T&gt;</c>), copied once into a list of the exact size.</summary>
    internal List<T> ReadList() => _rows.ReadList();

    /// <inheritdoc cref="ReadList"/>
    internal Task<List<T>> ReadListAsync(CancellationToken cancellationToken) => _rows.ReadListAsync(cancellationToken);

    /// <summary>Disposes the reader.</summary>
    public void Dispose() => _batches.Dispose();

    /// <inheritdoc cref="Dispose"/>
    public ValueTask DisposeAsync() => _batches.DisposeAsync();
}
