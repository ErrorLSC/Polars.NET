using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Files;

/// <summary>
/// The files of a dataset read by their columns, rows by a filter, the first ones alone, on several threads; what they say of their rows and values is told
/// (<see cref="DatasetStatistics"/>), and rows are passed over where the format counts them. The table of every format but Parquet, whose files say more (<see cref="ParquetBatchSource"/>).
/// </summary>
/// <param name="name">The table's name.</param>
/// <param name="dataset">The dataset's columns.</param>
/// <param name="columns">Those of them that are the table's, under its names; null for all as they are.</param>
/// <param name="options">How the dataset was opened.</param>
/// <param name="statistics">What the files say of the dataset.</param>
/// <param name="open">Opens a reader for a read.</param>
/// <param name="fromEnd">Whether that reader reads from the end; null: it never does.</param>
internal sealed class ReaderBatchSource(string name, Schema dataset, IReadOnlyList<TableColumn>? columns, DatasetOptions options, DatasetStatistics statistics, Func<DatasetRead, IDatasetBatchReader> open, Func<bool>? fromEnd = null)
    : DatasetBatchSource(name, dataset, columns, options), ISourceStatistics, IColumnStatisticsSource
{
    public override string Kind { get; } = options switch
    {
        CsvDatasetOptions => "CSV",
        JsonDatasetOptions => "JSON",
        IpcDatasetOptions => "Arrow",
        AvroDatasetOptions => "Avro",
        OrcDatasetOptions => "ORC",
        _ => "files",
    };

    /// <summary>
    /// Of records, each column they have: 64 ms to pass over the 2.9 million rows of 34 columns of a CSV file, 6 to 7 for each column of integers decoded; 565 and some 30 of JSON lines, 115 and 5 of Avro.
    /// </summary>
    public override double RowCost { get; } = options is CsvDatasetOptions or JsonDatasetOptions or AvroDatasetOptions ? 0.5 * dataset.FieldsList.Count : 0;

    public FSharpOption<long>? EstimatedRows => statistics.EstimatedRows is { } rows ? FSharpOption<long>.Some(rows) : null;

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => statistics.OfColumn(ColumnOf(column));

    public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) =>
        statistics.RangeOf(ColumnOf(column)) is var (least, greatest) ? FSharpOption<Tuple<LiteralValue, LiteralValue>>.Some(Tuple.Create(least, greatest)) : null;

    public override long? ExactRows => statistics.ExactRows;

    public override bool ReadsFromEnd => fromEnd?.Invoke() == true;

    public override long Skips(long rows, bool fromEnd) => !fromEnd && statistics.Skips ? rows : 0;

    protected override (Int128 Least, Int128 Greatest)? RangeOf(string name) =>
        statistics.RangeOf(ColumnOf(name)) is (LiteralValue.Int64 least, LiteralValue.Int64 greatest) ? (least.Item, greatest.Item) : null;

    protected override IDatasetBatchReader OpenReader(DatasetRead read) => open(read);

    public static ReaderBatchSource Of(string name, CsvDataset dataset, IReadOnlyList<TableColumn>? columns = null) => new(name, dataset.Schema, columns, dataset.Options, new TextDatasetStatistics(dataset.Store, dataset.Files, dataset.Versions, (text, whole) => Math.Max(0, TextDatasetStatistics.Lines(text, (byte?)dataset.Options.Quote, whole, (byte?)dataset.Options.LineEnd) - (dataset.Options.HasHeader ? 1 : 0))),
        read => dataset.OpenReader(new CsvReadOptions
    {
        Columns = read.Columns,
        Filter = read.Filter,
        FilterRows = read.Filter is not null || read.Tests.Count > 0,
        RowTests = read.Tests,
        MaxRows = read.Read.MostRows,
        MayEnd = read.Read.MayEnd,
        MaxDegreeOfParallelism = read.Read.Threads,
    }));

    public static ReaderBatchSource Of(string name, JsonDataset dataset, IReadOnlyList<TableColumn>? columns = null)
    {
        TextDatasetStatistics statistics = new(dataset.Store, dataset.Files, dataset.Versions, (text, whole) => dataset.Options.Format == JsonFormat.Document ? TextDatasetStatistics.Elements(text) : TextDatasetStatistics.Lines(text, null, whole));
        // (A line's end is one wherever it stands; of a document, or of compressed text, only what is before a place tells what is there.)
        return new(name, dataset.Schema, columns, dataset.Options, statistics, Open, () => dataset.Options is { Format: JsonFormat.Lines, FileRowIndexColumn: null } && statistics.ArePlain);

        JsonDatasetReader Open(DatasetRead read) => dataset.OpenReader(new JsonReadOptions
        {
            Columns = read.Columns,
            Filter = read.Filter,
            FilterRows = read.Filter is not null,
            FromEnd = read.Read.FromEnd,
            MaxRows = read.Read.MostRows,
            MayEnd = read.Read.MayEnd,
            MaxDegreeOfParallelism = read.Read.Threads,
            // (Columns that are members' take the keys that name them in any case, as JsonReader<T> reads a file.)
            KeysIgnoreCase = columns is not null,
        });
    }

    public static ReaderBatchSource Of(string name, IpcDataset dataset, IReadOnlyList<TableColumn>? columns = null) => new(name, dataset.Schema, columns, dataset.Options, new IpcDatasetStatistics(dataset),
        read => dataset.OpenReader(new IpcReadOptions
    {
        SkipRows = read.Read.SkipRows,
        FromEnd = read.Read.FromEnd,
        Columns = read.Columns,
        Filter = read.Filter,
        FilterRows = read.Filter is not null || read.Tests.Count > 0,
        RowTests = read.Tests,
        MaxRows = read.Read.MostRows,
        MayEnd = read.Read.MayEnd,
        MaxDegreeOfParallelism = read.Read.Threads,
    }), () => dataset.Options.FileRowIndexColumn is null);

    public static ReaderBatchSource Of(string name, OrcDataset dataset, IReadOnlyList<TableColumn>? columns = null) => new(name, dataset.Schema, columns, dataset.Options, new OrcDatasetStatistics(dataset),
        read => dataset.OpenReader(new OrcReadOptions
    {
        SkipRows = read.Read.SkipRows,
        FromEnd = read.Read.FromEnd,
        Columns = read.Columns,
        Filter = read.Filter,
        FilterRows = read.Filter is not null || read.Tests.Count > 0,
        RowTests = read.Tests,
        MaxRows = read.Read.MostRows,
        MayEnd = read.Read.MayEnd,
        MaxDegreeOfParallelism = read.Read.Threads,
    }), static () => true);

    public static ReaderBatchSource Of(string name, AvroDataset dataset, IReadOnlyList<TableColumn>? columns = null) => new(name, dataset.Schema, columns, dataset.Options, new AvroDatasetStatistics(dataset),
        read => dataset.OpenReader(new AvroReadOptions
    {
        SkipRows = read.Read.SkipRows,
        Columns = read.Columns,
        Filter = read.Filter,
        FilterRows = read.Filter is not null,
        MaxRows = read.Read.MostRows,
        MayEnd = read.Read.MayEnd,
        MaxDegreeOfParallelism = read.Read.Threads,
    }));
}
