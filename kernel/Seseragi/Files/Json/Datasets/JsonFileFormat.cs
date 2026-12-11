using Apache.Arrow;
using Kaminari.Seseragi.Files.IO.Writing;
using Kaminari.Seseragi.Files.Json.Writing;

namespace Kaminari.Seseragi.Files.Json;

/// <summary>
/// JSON files (lines or documents, compressed or not: <see cref="JsonWriteOptions"/>) for a
/// <see cref="DatasetSink{TPartition}"/>: written by <see cref="JsonWriter"/> with the options given. Runs of rows and the cells
/// read of a batch are as <see cref="TextFileFormat{TCell}"/> writes them. Files written side by side share the
/// dataset's threads (<see cref="EncodeBudget"/>): a batch that feeds one file is encoded on every thread the others
/// leave free. The files' columns are the declared schema's fields (their metadata says how some are
/// written: GUIDs, objects), whatever the batches' own fields carry.
/// </summary>
internal sealed class JsonFileFormat(JsonWriteOptions options, Schema declared) : TextFileFormat<JsonCell>(BatchRows)
{
    /// <summary>The rows from which a run is written as it is (encoded on the writer's threads).</summary>
    internal const int BatchRows = 64 * 1024;

    private Schema? _schema;
    private JsonWriteOptions? _options;

    public override string Extension => (options.Format == JsonFormat.Document ? ".json" : ".jsonl") + options.Compression switch
    {
        JsonCompression.Gzip => ".gz",
        JsonCompression.Zstd => ".zst",
        _ => "",
    };

    public override void Prepare(Schema schema, bool sideBySide, int threads, bool measured)
    {
        _schema = new Schema([.. schema.FieldsList.Select(f => declared.GetFieldByName(f.Name) ?? f)], schema.Metadata);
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

    protected override (RowWriter<JsonCell> Rows, Func<RecordBatch, BatchCells<JsonCell>> CellsOf) Create(Stream stream)
    {
        Schema schema = _schema!;
        return (JsonWriter.Create(stream, schema, _options).Rows, batch => JsonWriter.CellsOf(batch, schema));
    }
}
