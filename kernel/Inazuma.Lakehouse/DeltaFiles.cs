using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using StructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>New files of a Delta table, split by partition and size, into which batches of its rows are written; nothing of them is in the table before a commit says so.</summary>
/// <param name="files">The table's files, which forgets none of those made here until they are committed.</param>
/// <param name="schema">The table's columns.</param>
/// <param name="partitions">Those it is partitioned by.</param>
/// <param name="properties">The table's properties.</param>
/// <param name="isChangeData">Whether they are files of the change data feed, whose rows say what was done with them.</param>
/// <param name="inBuckets">Whether the last column is one of whole numbers, none of the table's, whose every value has files of its own; it is in none of them.</param>
/// <param name="mostRows">The rows at which a file ends, whatever its size; 0: each partition is one file. Null: a file ends at the size the table aims at.</param>
internal sealed class DeltaFiles(TrackingFileSystem files, StructType schema, string[] partitions, IReadOnlyDictionary<string, string> properties, bool isChangeData, long? mostRows = null, bool inBuckets = false) : IDisposable
{
    /// <summary>The last column of rows that are written in buckets, which says in which files of its own a row goes.</summary>
    public const string Bucket = "\u0002bucket";

    private const string ChangeType = "_change_type";

    private readonly bool _isMapped = TableFeatures.ColumnMappingModeOf(properties) != ColumnMappingMode.None;
    private readonly int _prefix = FilePrefixes.ForDataFiles(properties);
    private readonly List<(string Path, Dictionary<string, string?> Values)> _named = [];
    private Schema? _inFiles;
    private DatasetSink<Dictionary<string, string?>>? _sink;

    /// <summary>How many rows were written.</summary>
    public long Rows { get; private set; }

    /// <summary>Writes rows, which stay the caller's.</summary>
    /// <param name="batch">A batch whose first columns are the table's, each of its type.</param>
    /// <param name="change">What was done with the rows, for change data.</param>
    public void Write(RecordBatch batch, string? change = null)
    {
        _sink ??= Opened(batch.Schema);
        // (The batch's arrays, under the names the files have: not to be disposed apart.)
        IArrowArray[] columns = [.. schema.Fields.Select((_, i) => _isMapped ? ArrowRelabel.Of(batch.Column(i), _inFiles!.FieldsList[i].DataType) : batch.Column(i))];
        using IArrowArray? changes = isChangeData ? ConstantArrays.String(change!, batch.Length, view: true) : null;
        _sink.Write([new RecordBatch(_inFiles, [.. columns, .. changes is null ? (IArrowArray[])[] : [changes], .. inBuckets ? (IArrowArray[])[batch.Column(batch.ColumnCount - 1)] : []], batch.Length)]);
        Rows += batch.Length;
    }

    /// <summary>Waits while the files hold more memory than they may.</summary>
    public ValueTask HoldMemoryAsync(bool async) => _sink?.HoldMemoryAsync(async) ?? ValueTask.CompletedTask;

    /// <summary>Completes the files; their footers are the caller's.</summary>
    public async ValueTask<List<WrittenFile>> FinishAsync(bool async)
    {
        if (_sink is null) return [];
        List<SunkFile<Dictionary<string, string?>>> sunk = await _sink.FinishAsync(async).ConfigureAwait(false);
        Dictionary<string, Dictionary<string, string?>> valuesOf = _named.ToDictionary(static n => n.Path, static n => n.Values, StringComparer.Ordinal);
        return [.. sunk.Select(f => new WrittenFile(f.Path, valuesOf[f.Path], f.Bytes, (ParquetFooter)f.Footer!))];
    }

    /// <summary>Leaves the files that are open. (Those that were completed are deleted with all others of the write.)</summary>
    public ValueTask GiveUpAsync(bool async) => _sink?.GiveUpAsync(async) ?? ValueTask.CompletedTask;

    public void Dispose() => _sink?.Dispose();

    private DatasetSink<Dictionary<string, string?>> Opened(Schema rows)
    {
        string[] names = [.. schema.Fields.Select(static f => f.Name)];
        StructField[] data = [.. schema.Fields.Where(f => !partitions.Contains(f.Name))];
        // (For Iceberg's readers the partition columns are in the files too.)
        if (IcebergCompat.WritesIcebergFiles(properties)) data = [.. data, .. partitions.Select(p => schema.Field(p)!)];
        int[] keys = [.. partitions.Select(p => names.IndexOf(p)), .. inBuckets ? (int[])[names.Length] : []];
        _inFiles = new([.. schema.Fields.Select((f, i) => DataFiles.InFile(rows.FieldsList[i], f)), .. isChangeData ? (Field[])[new(ChangeType, StringViewType.Default, true)] : [], .. inBuckets ? (Field[])[new(Bucket, UInt32Type.Default, true)] : []], null);
        return new(new DatasetSinkSettings(new TableFileStore(files), new TableFiles(data), keys, [.. keys.Select(static _ => true)],
            [.. data.Select(f => names.IndexOf(f.Name)), .. isChangeData ? (int[])[names.Length] : []], MaxRowsPerFile: mostRows ?? 0,
            mostRows is not null ? 0 : (long)Math.Min(DataFiles.TargetFileSize(properties), long.MaxValue), DatasetSink<object>.DefaultBudget, Environment.ProcessorCount, SyncOnCommit: false), Describe, PathFor);
    }

    private Dictionary<string, string?> Describe(PartitionRow? row)
    {
        Dictionary<string, string?> values = new(StringComparer.Ordinal);
        for (int p = 0; p < partitions.Length; p++) values[partitions[p]] = DataFiles.PartitionText(row!.Value.Keys[p], row.Value.Row, schema.Field(partitions[p])!.Type);
        // (An empty text is none for a partition.)
        string[] missing = [.. partitions.Where(p => values[p] is null && !schema.Field(p)!.Nullable)];
        return missing.Length == 0 ? values : throw new DeltaNotNullViolationException(missing);
    }

    private string PathFor(Dictionary<string, string?> values, long index)
    {
        string path = DataFiles.PathOf(schema, partitions, values, index, isChangeData, _prefix, ".snappy.parquet");
        files.Track(path);
        _named.Add((path, values));
        return path;
    }

    // Parquet files as Spark writes them: field ids where the table maps its columns, whole bounds, for the log to cut.
    private sealed class TableFiles(StructField[] columns) : DatasetFileFormat
    {
        private ParquetFileFormat? _files;

        public override string Extension => ".parquet";

        public override void Prepare(Schema schema, bool sideBySide, int threads, bool measured)
        {
            var (written, maps) = DataFiles.WriterSchema(schema, columns);
            _files = new(new ParquetWriteOptions { Compression = Compression.Snappy, StatisticsTruncateLength = null, StoreArrowSchema = false, MapColumns = maps }, takeBatches: false);
            _files.Prepare(written, sideBySide, threads, measured);
        }

        public override DatasetFileWriter Open(Stream stream) => _files!.Open(stream);
    }
}
