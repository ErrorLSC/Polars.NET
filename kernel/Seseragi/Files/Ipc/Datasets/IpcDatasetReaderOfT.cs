using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;

namespace Kaminari.Seseragi.Files.Ipc;

/// <summary>
/// The rows of a dataset as <typeparamref name="T"/>, mapped by member name as <see cref="IpcReader{T}"/> maps a file's
/// (names matched ignoring case; partition columns and the file path column are members too), read file after file
/// through <see cref="IpcDatasetReader"/> (columns converted to the dataset's types). A <c>where</c> predicate is
/// translated by the query compiler and pushed into the read: conjuncts over partition members decide which files are
/// read, the others filter each file's rows; those it cannot translate, or that the reader cannot evaluate exactly over
/// the dataset's types, are evaluated on the rows as the compiler's client evaluation policy allows. Batches are turned
/// into rows on several threads at once, the rows delivered in order.
/// </summary>
public sealed class IpcDatasetReader<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : DatasetRowReader<T>
{
    internal IpcDatasetReader(IpcDataset dataset, Expression<Func<T, bool>>? where, IpcReadOptions? options)
        : this(Open(dataset, where, options))
    {
    }

    private IpcDatasetReader((IpcDatasetReader Inner, TypedPlan<T> Plan, int Threads) open) : base(open.Inner, open.Plan, open.Threads) => Inner = open.Inner;

    /// <summary>The dataset's reader of the batches, opened with the plan's options; the plan; the threads making rows.</summary>
    private static (IpcDatasetReader Inner, TypedPlan<T> Plan, int Threads) Open(IpcDataset dataset, Expression<Func<T, bool>>? where, IpcReadOptions? options)
    {
        options ??= new IpcReadOptions();
        string? path = dataset.Options.FilePathColumn;
        TypedPlan<T> plan = TypedRows.Plan(where, [.. dataset.Schema.FieldsList.Select(f => f.Name)], _ => dataset.FilterSchema(), options.TypedRequest, "dataset");
        // The file path column is not selected: every batch carries it.
        options = options.Typed(plan, DatasetFiles.Without(plan.Columns, path));
        return (dataset.OpenReader(options), plan, options.MaxDegreeOfParallelism);
    }

    /// <summary>The reader of the batches (tests).</summary>
    internal IpcDatasetReader Inner { get; }
}
