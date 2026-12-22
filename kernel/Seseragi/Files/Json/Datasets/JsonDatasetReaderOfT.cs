using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;

namespace Kaminari.Seseragi.Files.Json;

/// <summary>
/// The rows of a JSON dataset as <typeparamref name="T"/>, mapped as <see cref="JsonReader{T}"/> maps a file's (the
/// dataset's columns are the files' and the partitions'; names matched ignoring case; partition columns and the file
/// path column are members too), read file after file through <see cref="JsonDatasetReader"/>. A <c>where</c> predicate is
/// translated by the query compiler and pushed into the read: conjuncts over partition members decide which files are
/// read, the others filter each file's rows as they are decoded; those it cannot translate, or that the reader cannot
/// evaluate exactly, are evaluated on the rows as the compiler's client evaluation policy allows. Batches are turned into
/// rows on several threads at once, the rows delivered in order.
/// </summary>
/// <remarks>
/// The columns from files are the members' (as <see cref="JsonReader{T}"/> reads a file: GUIDs from strings, enums from
/// names or numbers, dictionaries keyed by strings from objects, nothing inferred), not the dataset's own; members a
/// partition column names (ignoring case) are the paths' values.
/// </remarks>
public sealed class JsonDatasetReader<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : DatasetRowReader<T>
{
    internal JsonDatasetReader(JsonDataset dataset, Expression<Func<T, bool>>? where, JsonReadOptions? options)
        : this(Open(dataset, where, options))
    {
    }

    private JsonDatasetReader((JsonDatasetReader Inner, TypedPlan<T> Plan, int Threads) open) : base(open.Inner, open.Plan, open.Threads) => Inner = open.Inner;

    /// <summary>The dataset's reader of the batches, opened with the plan's options; the plan; the threads making rows.</summary>
    private static (JsonDatasetReader Inner, TypedPlan<T> Plan, int Threads) Open(JsonDataset dataset, Expression<Func<T, bool>>? where, JsonReadOptions? options)
    {
        options ??= new JsonReadOptions();
        if (options.RowIndexColumn is not null) throw new ArgumentException("Rows take no row index column.", nameof(options));
        // The members' columns, as JsonReader<T> reads them (GUIDs, enums, dictionaries as objects), not the dataset's own.
        dataset = dataset.Typed(JsonRowSchema<T>.Read);
        string? path = dataset.Options.FilePathColumn;
        TypedPlan<T> plan = TypedRows.Plan(where, [.. dataset.Schema.FieldsList.Select(f => f.Name)], _ => dataset.FilterSchema(),
            options.TypedRequest, "dataset");
        // The file path column is not selected: every batch carries it.
        options = options.Typed(plan, DatasetFiles.Without(plan.Columns, path)) with { KeysIgnoreCase = true };
        return (dataset.OpenReader(options), plan, options.MaxDegreeOfParallelism);
    }

    /// <summary>The reader of the batches (tests).</summary>
    internal JsonDatasetReader Inner { get; }
}
