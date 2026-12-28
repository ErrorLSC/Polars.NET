using Apache.Arrow;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;

namespace Kaminari.Inazuma.Files;

/// <summary>
/// The files of a dataset of which nothing is known but how to read them: their columns, rows by a filter, the first ones alone, on
/// several threads. The table of every format but Parquet, whose files say more (<see cref="ParquetBatchSource"/>).
/// </summary>
/// <param name="name">The table's name.</param>
/// <param name="dataset">The dataset's columns.</param>
/// <param name="columns">Those of them that are the table's, under its names; null for all as they are.</param>
/// <param name="options">How the dataset was opened.</param>
/// <param name="open">Opens a reader for a read.</param>
internal sealed class ReaderBatchSource(string name, Schema dataset, IReadOnlyList<TableColumn>? columns, DatasetOptions options, Func<DatasetRead, IDatasetBatchReader> open)
    : DatasetBatchSource(name, dataset, columns, options.FileRowIndexColumn)
{
    protected override IDatasetBatchReader OpenReader(DatasetRead read) => open(read);

    public static ReaderBatchSource Of(string name, CsvDataset dataset, IReadOnlyList<TableColumn>? columns = null) => new(name, dataset.Schema, columns, dataset.Options, read => dataset.OpenReader(new CsvReadOptions
    {
        Columns = read.Columns,
        Filter = read.Filter,
        FilterRows = read.Filter is not null,
        MaxRows = read.Read.MostRows,
        MaxDegreeOfParallelism = read.Read.Threads,
    }));

    public static ReaderBatchSource Of(string name, JsonDataset dataset, IReadOnlyList<TableColumn>? columns = null) => new(name, dataset.Schema, columns, dataset.Options, read => dataset.OpenReader(new JsonReadOptions
    {
        Columns = read.Columns,
        Filter = read.Filter,
        FilterRows = read.Filter is not null,
        MaxRows = read.Read.MostRows,
        MaxDegreeOfParallelism = read.Read.Threads,
        // (Columns that are members' take the keys that name them in any case, as JsonReader<T> reads a file.)
        KeysIgnoreCase = columns is not null,
    }));

    public static ReaderBatchSource Of(string name, IpcDataset dataset, IReadOnlyList<TableColumn>? columns = null) => new(name, dataset.Schema, columns, dataset.Options, read => dataset.OpenReader(new IpcReadOptions
    {
        Columns = read.Columns,
        Filter = read.Filter,
        FilterRows = read.Filter is not null,
        MaxRows = read.Read.MostRows,
        MaxDegreeOfParallelism = read.Read.Threads,
    }));

    public static ReaderBatchSource Of(string name, OrcDataset dataset, IReadOnlyList<TableColumn>? columns = null) => new(name, dataset.Schema, columns, dataset.Options, read => dataset.OpenReader(new OrcReadOptions
    {
        Columns = read.Columns,
        Filter = read.Filter,
        FilterRows = read.Filter is not null,
        MaxRows = read.Read.MostRows,
        MaxDegreeOfParallelism = read.Read.Threads,
    }));

    public static ReaderBatchSource Of(string name, AvroDataset dataset, IReadOnlyList<TableColumn>? columns = null) => new(name, dataset.Schema, columns, dataset.Options, read => dataset.OpenReader(new AvroReadOptions
    {
        Columns = read.Columns,
        Filter = read.Filter,
        FilterRows = read.Filter is not null,
        MaxRows = read.Read.MostRows,
        MaxDegreeOfParallelism = read.Read.Threads,
    }));
}
