using Apache.Arrow;
using Kaminari.Seseragi.Files.Csv.Writing;
using Kaminari.Seseragi.Files.IO.Writing;

namespace Kaminari.Seseragi.Files.Csv;

/// <summary>
/// CSV files (their header, byte order mark, encoding and compression as <see cref="CsvWriteOptions"/> says, every file
/// its own) for a <see cref="DatasetSink{TPartition}"/>: written by <see cref="CsvWriter"/> with the options given. Runs of rows and the
/// cells read of a batch are as <see cref="TextFileFormat{TCell}"/> writes them. Files written side by
/// side share the dataset's threads (<see cref="EncodeBudget"/>): a batch that feeds one file is encoded on every thread
/// the others leave free. Columns of <paramref name="declared"/> (the dataset's schema: typed rows' marks of GUIDs and
/// decimals) give their metadata to the columns of the same name in the batches.
/// </summary>
internal sealed class CsvFileFormat(CsvWriteOptions options, Schema? declared = null) : TextFileFormat<CsvCell>(BatchRows)
{
    /// <summary>The rows from which a run is written as it is (encoded on the writer's threads).</summary>
    internal const int BatchRows = 64 * 1024;

    private Schema? _schema;
    private CsvWriteOptions? _options;

    public override string Extension => ".csv" + options.Compression switch
    {
        CsvCompression.Gzip => ".gz",
        CsvCompression.Zstd => ".zst",
        _ => "",
    };

    public override void Prepare(Schema schema, bool sideBySide, int threads, bool measured)
    {
        _schema = declared is null ? schema
            : new Schema([.. schema.FieldsList.Select(f => declared.GetFieldByName(f.Name) is { Metadata: { Count: > 0 } marks } && f.Metadata is null or { Count: 0 }
                ? new Field(f.Name, f.DataType, f.IsNullable, marks) : f)], schema.Metadata);
        _options = options with
        {
            LeaveOpen = true,
            BatchOwnership = BatchOwnership.Caller,
            // Files side by side share the dataset's threads: a batch feeding one partition is encoded on every thread
            // the others leave free, and all of them never encode on more.
            MaxDegreeOfParallelism = threads,
            Budget = sideBySide ? new EncodeBudget(threads) : null,
        };
    }

    protected override (RowWriter<CsvCell> Rows, Func<RecordBatch, BatchCells<CsvCell>> CellsOf) Create(Stream stream)
    {
        CsvWriter writer = CsvWriter.Create(stream, _schema!, _options);
        return (writer.Rows, writer.CellsOf);
    }
}
