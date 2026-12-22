using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// The rows of a dataset as <typeparamref name="T"/>, mapped by member name as <see cref="ParquetReader{T}"/> maps a
/// file's (names matched ignoring case; partition columns and the file path column are members too), read file
/// after file through <see cref="ParquetDatasetReader"/> (columns converted to the dataset's types). A <c>where</c>
/// predicate is translated by the query compiler and pushed into the read: conjuncts over partition members decide
/// which files are read, the others prune and filter each file; those it cannot translate, or that the reader cannot
/// evaluate exactly over the dataset's types, are evaluated on the rows as the compiler's client evaluation policy
/// allows. Batches are turned into rows on several threads at once, the rows delivered in order.
/// </summary>
public sealed class ParquetDatasetReader<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : DatasetRowReader<T>
{
    internal ParquetDatasetReader(ParquetDataset dataset, Expression<Func<T, bool>>? where, ParquetReadOptions? options)
        : this(Open(dataset, where, options))
    {
    }

    private ParquetDatasetReader((ParquetDatasetReader Inner, TypedPlan<T> Plan, int Threads) open) : base(open.Inner, open.Plan, open.Threads) => Inner = open.Inner;

    /// <summary>The dataset's reader of the batches, opened with the plan's options; the plan; the threads making rows.</summary>
    private static (ParquetDatasetReader Inner, TypedPlan<T> Plan, int Threads) Open(ParquetDataset dataset, Expression<Func<T, bool>>? where, ParquetReadOptions? options)
    {
        options ??= new ParquetReadOptions();
        string? path = dataset.Options.FilePathColumn;
        TypedPlan<T> plan = TypedRows.Plan(where, [.. dataset.Schema.FieldsList.Select(f => f.Name)],
            columns => dataset.FilterSchema(options with { Columns = columns }), options.TypedRequest, "dataset");
        ParquetReadOptions typed = options.Typed(plan);
        // The file path column is not selected: every batch carries it.
        ParquetReadOptions selected = typed with { Columns = DatasetFiles.Without(typed.Columns, path) };
        return (dataset.OpenReader(selected), plan, options.MaxDegreeOfParallelism);
    }

    /// <summary>The reader of the batches (tests).</summary>
    internal ParquetDatasetReader Inner { get; }
}
