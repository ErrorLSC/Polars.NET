using System.Buffers.Binary;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// The rows of one data file that a position delete file deletes: the data file's path exactly as the manifests name
/// it, and its row positions (in native memory; ascending, each once, when read).
/// </summary>
internal sealed class DeletedRows(string dataFile) : IDisposable
{
    private NativeArray<long> _positions = new(16);
    private int _count;
    private bool _ordered = true; // ascending without repeats

    /// <summary>The data file's path as the manifests name it.</summary>
    public string DataFile => dataFile;

    /// <summary>How many positions are deleted.</summary>
    public int Count
    {
        get
        {
            Order();
            return _count;
        }
    }

    /// <summary>The positions deleted: ascending, each once.</summary>
    public ReadOnlySpan<long> Positions
    {
        get
        {
            Order();
            return _positions.AsSpan(0, _count);
        }
    }

    /// <summary>Adds positions (in any order; repeats are dropped).</summary>
    public void Add(ReadOnlySpan<long> positions)
    {
        if (positions.IsEmpty) return;
        int count = checked(_count + positions.Length);
        if (count > _positions.Capacity) _positions.Grow(Math.Max(count, _positions.Capacity * 2), _count);
        Span<long> into = _positions.AsSpan(_count, positions.Length);
        positions.CopyTo(into);
        if (_ordered)
        {
            long previous = _count == 0 ? long.MinValue : _positions[_count - 1];
            foreach (long p in positions)
            {
                if (p <= previous)
                {
                    _ordered = false;
                    break;
                }
                previous = p;
            }
        }
        _count = count;
    }

    /// <summary>Sorts the positions and drops repeats (once, before they are read).</summary>
    private void Order()
    {
        if (_ordered) return;
        Span<long> all = _positions.AsSpan(0, _count);
        all.Sort();
        int kept = 0;
        for (int i = 0; i < all.Length; i++)
        {
            if (kept > 0 && all[i] == all[kept - 1]) continue;
            all[kept++] = all[i];
        }
        _count = kept;
        _ordered = true;
    }

    public void Dispose() => _positions.Dispose();
}

/// <summary>The rows deleted of several data files, by the files' paths as the manifests name them; disposing it disposes them.</summary>
internal sealed class DeletedRowsByFile() : Dictionary<string, DeletedRows>(StringComparer.Ordinal), IDisposable
{
    /// <summary>Adds rows, each by its data file's path and its position there.</summary>
    /// <param name="paths">The paths: texts or binaries.</param>
    /// <param name="positions">The positions, as many.</param>
    public void Add(IArrowArray paths, ReadOnlySpan<long> positions)
    {
        // The rows come file by file (mostly): a path is made a string only where it changes.
        for (int start = 0, end; start < paths.Length; start = end)
        {
            ReadOnlySpan<byte> path = ArrowBytes.Of(paths, start);
            for (end = start + 1; end < paths.Length && ArrowBytes.Of(paths, end).SequenceEqual(path);) end++;
            string name = Encoding.UTF8.GetString(path);
            if (!TryGetValue(name, out DeletedRows? rows)) this[name] = rows = new(name);
            rows.Add(positions[start..end]);
        }
    }

    public void Dispose()
    {
        foreach (DeletedRows rows in Values) rows.Dispose();
    }
}

/// <summary>
/// The format a table's position delete files are written in: Parquet, Avro or ORC, compressed as the table's
/// properties say, Parquet's row group size and ORC's options (stripe size, codec).
/// </summary>
internal sealed record PositionDeleteFormat(TableFileFormat Format, IParquetCompression ParquetCompression, IAvroCompression AvroCompression, long RowGroupBytes,
    OrcWriteOptions? Orc = null)
{
    /// <summary>The files' name extension (<c>.parquet</c>, <c>.avro</c>, <c>.orc</c>).</summary>
    public string Extension => Format switch
    {
        TableFileFormat.Avro => ".avro",
        TableFileFormat.Orc => ".orc",
        _ => ".parquet",
    };
}

/// <summary>
/// Writes position delete files as Iceberg's Java library (1.12) writes them for format version 2: the columns
/// <c>file_path</c> (id 2147483546) and <c>pos</c> (id 2147483545), both required, rows ordered by path and position;
/// the delete schema (with its docs) as <c>iceberg.schema</c> and <c>delete-type</c> <c>position</c> in the Parquet
/// key-value metadata or the Avro header (a record named <c>table</c>); in an ORC file only <c>delete-type</c> in its
/// user metadata, the columns' types with their Iceberg attributes. The manifest entry holds what Java's holds: a
/// Parquet or ORC file's column sizes and row group (stripe) offsets, and the
/// bounds of both columns only when the file deletes rows of one data file (its whole path: other writers know a
/// file-scoped delete file by lower and upper path being equal; an ORC file keeps no bound of a path longer than its
/// statistics keep); no counts; an Avro file's no metrics at all.
/// </summary>
internal static class PositionDeleteFiles
{
    public const int FilePathId = 2147483546, PosId = 2147483545;

    /// <summary>The schema of position delete files (format version 2: no <c>row</c> column).</summary>
    public static readonly IcebergSchema Schema = new(0, new IcebergStruct(
    [
        new IcebergField(FilePathId, "file_path", true, IcebergPrimitive.String, "Path of a file in which a deleted row is stored"),
        new IcebergField(PosId, "pos", true, IcebergPrimitive.Long, "Ordinal position of a deleted row in the data file"),
    ]), []);

    private static readonly Apache.Arrow.Schema Arrow = new(
    [
        ArrowFieldIds.With(new Field("file_path", StringType.Default, nullable: false), FilePathId),
        ArrowFieldIds.With(new Field("pos", Int64Type.Default, nullable: false), PosId),
    ], null);

    /// <summary>The columns as an ORC file holds them: with their Iceberg attributes.</summary>
    private static readonly Apache.Arrow.Schema OrcArrow = IcebergOrcSchema.Annotate(Arrow, Schema);

    /// <summary>Rows per batch handed to the writer.</summary>
    private const int BatchRows = 1 << 16;

    /// <summary>
    /// Writes a position delete file of <paramref name="rows"/> (ordered by data file path here) at
    /// <paramref name="relative"/> in <paramref name="files"/>, created only if no file is there; its entry, of
    /// <paramref name="specId"/> and <paramref name="partition"/> (the data files'), named <paramref name="location"/>.
    /// </summary>
    /// <exception cref="IcebergException">A file is at the path already.</exception>
    public static ContentFile Write(IWritableFileSystem files, string relative, string location, PositionDeleteFormat format,
        IReadOnlyList<DeletedRows> rows, int specId, object?[] partition) =>
        DualMode.Sync(WriteAsync(files, relative, location, format, rows, specId, partition, async: false, default));

    /// <inheritdoc cref="Write"/>
    public static async ValueTask<ContentFile> WriteAsync(IWritableFileSystem files, string relative, string location, PositionDeleteFormat format, IReadOnlyList<DeletedRows> rows, int specId, object?[] partition, bool async, CancellationToken cancellationToken)
    {
        DeletedRows[] ordered = [.. rows.Where(static r => r.Count > 0).OrderBy(static r => r.DataFile, StringComparer.Ordinal)];
        if (ordered.Length == 0) throw new ArgumentException("A position delete file deletes at least one row.", nameof(rows));
        long count = ordered.Sum(static r => (long)r.Count);
        byte[] schemaBytes = MetadataJson.SchemaJson(Schema);
        string schemaJson = Encoding.UTF8.GetString(schemaBytes);

        FileWriteStream stream = files.OpenWrite(relative, createOnly: true);
        stream.SyncOnCommit = false;
        long size;
        FileMetaData? footer = null;
        OrcWriteResult? orc = null;
        try
        {
            if (format.Format == TableFileFormat.Orc)
            {
                using var writer = OrcWriter.Create(stream, OrcArrow, (format.Orc ?? new OrcWriteOptions()) with
                {
                    UserMetadata = [new("delete-type", "position"u8.ToArray())],
                    LeaveOpen = true,
                });
                foreach (RecordBatch batch in Batches(ordered))
                    using (batch)
                        writer.Write(batch);
                orc = writer.Complete();
            }
            else if (format.Format == TableFileFormat.Avro)
            {
                using var writer = AvroWriter.Create(stream, Arrow, new AvroWriteOptions
                {
                    WriterSchema = IcebergAvroSchema.Of(Schema),
                    FieldMatching = AvroFieldMatching.ByFieldId,
                    Compression = format.AvroCompression,
                    Metadata = new Dictionary<string, byte[]>(StringComparer.Ordinal)
                    {
                        ["iceberg.schema"] = schemaBytes,
                        ["delete-type"] = "position"u8.ToArray(),
                    },
                }, leaveOpen: true);
                foreach (RecordBatch batch in Batches(ordered))
                    using (batch)
                        writer.Write(batch);
                writer.Complete();
            }
            else
            {
                using var writer = ParquetWriter.Create(stream, Arrow, new ParquetWriteOptions
                {
                    Compression = format.ParquetCompression,
                    RowGroupBytes = format.RowGroupBytes,
                    StoreArrowSchema = false,
                    StatisticsTruncateLength = null,
                    MaxDegreeOfParallelism = 1,
                    Metadata = new Dictionary<string, string>(StringComparer.Ordinal) { ["iceberg.schema"] = schemaJson, ["delete-type"] = "position" },
                }, leaveOpen: true);
                foreach (RecordBatch batch in Batches(ordered))
                    using (batch)
                        writer.Write(batch);
                writer.Complete();
                footer = writer.Metadata.Thrift;
            }
            size = stream.Position;
            if (!(async ? await stream.CommitAsync(cancellationToken).ConfigureAwait(false) : stream.Commit())) throw new IcebergException($"The file '{location}' exists already; a delete file is never replaced.");
        }
        finally
        {
            stream.Dispose();
        }

        var file = new ContentFile
        {
            Status = EntryStatus.Added,
            DataSequenceNumber = 0,
            FileSequenceNumber = 0,
            Content = FileContent.PositionDeletes,
            FilePath = location,
            FileFormat = format.Format.ToString().ToUpperInvariant(),
            SpecId = specId,
            Partition = partition,
            RecordCount = count,
            FileSizeInBytes = size,
        };
        if (orc is not null) return Orc(file, orc, ordered);
        if (footer is null) return file;
        long pathBytes = 0, posBytes = 0;
        foreach (RowGroup group in footer.RowGroups)
        {
            pathBytes += group.Columns[0].MetaData?.TotalCompressedSize ?? 0;
            posBytes += group.Columns[1].MetaData?.TotalCompressedSize ?? 0;
        }
        file = file with
        {
            ColumnSizes = [(FilePathId, pathBytes), (PosId, posBytes)],
            SplitOffsets = [.. footer.RowGroups.Select(DataFileMetrics.Start).Order()],
        };
        if (ordered.Length > 1) return file;
        // One data file's rows: the bounds of both columns (the path whole).
        DeletedRows only = ordered[0];
        byte[] path = Encoding.UTF8.GetBytes(only.DataFile);
        return file with
        {
            LowerBounds = [(FilePathId, path), (PosId, LittleEndianBytes.Int64(only.Positions[0]))],
            UpperBounds = [(FilePathId, path), (PosId, LittleEndianBytes.Int64(only.Positions[^1]))],
        };
    }

    /// <summary>An ORC delete file's metrics: as a Parquet one's, from the file's statistics.</summary>
    private static ContentFile Orc(ContentFile file, OrcWriteResult orc, DeletedRows[] ordered)
    {
        file = file with
        {
            ColumnSizes = [(FilePathId, (long)orc.ColumnBytes[1]), (PosId, (long)orc.ColumnBytes[2])],
            // Every stripe's offset, one stripe's too (as Java's ORC delete files have them; its data files only from two).
            SplitOffsets = [.. orc.Stripes.Select(static s => (long)s.Offset)],
        };
        if (ordered.Length > 1) return file;
        List<(int, byte[])> lower = [], upper = [];
        if (orc.Statistics[1] is { StringMin: { } min, StringMax: { } max })
        {
            lower.Add((FilePathId, min));
            upper.Add((FilePathId, max));
        }
        if (orc.Statistics[2] is { IntMin: long first, IntMax: long last })
        {
            lower.Add((PosId, LittleEndianBytes.Int64(first)));
            upper.Add((PosId, LittleEndianBytes.Int64(last)));
        }
        return file with { LowerBounds = [.. lower], UpperBounds = [.. upper] };
    }

    /// <summary>Whether a position delete file deletes rows of <paramref name="dataFile"/> only, as its entry's bounds tell (or its referenced data file).</summary>
    public static bool ScopedTo(ContentFile delete, string dataFile) => ReferencedFile(delete) == dataFile;

    /// <summary>
    /// The one data file a position delete file (or deletion vector) deletes rows of: its referenced data file, else
    /// its path bounds when they are equal (Java's <c>ContentFileUtil.referencedDataFile</c>); null for one that may
    /// delete rows of several (partition-scoped) and for an equality delete file.
    /// </summary>
    public static string? ReferencedFile(ContentFile delete)
    {
        if (delete.Content != FileContent.PositionDeletes) return null;
        if (delete.ReferencedDataFile is { } referenced) return referenced;
        byte[]? lower = PathBound(delete.LowerBounds), upper = PathBound(delete.UpperBounds);
        return lower is null || upper is null || !lower.AsSpan().SequenceEqual(upper) ? null : Encoding.UTF8.GetString(lower);
    }

    /// <summary>
    /// Whether a position delete file (or deletion vector) may delete rows of <paramref name="dataFile"/>, as its entry
    /// tells: of the data file's partition, and naming it (its referenced data file), or with the path among its path
    /// bounds (none: any path).
    /// </summary>
    public static bool MayDeleteFrom(ContentFile delete, ContentFile dataFile)
    {
        if (delete.Content != FileContent.PositionDeletes || delete.SpecId != dataFile.SpecId
            || PartitionKeys.TupleKey(delete.Partition) != PartitionKeys.TupleKey(dataFile.Partition)) return false;
        if (delete.ReferencedDataFile is { } referenced) return referenced == dataFile.FilePath;
        byte[] path = Encoding.UTF8.GetBytes(dataFile.FilePath);
        return (PathBound(delete.LowerBounds) is not { } lower || lower.AsSpan().SequenceCompareTo(path) <= 0)
               && (PathBound(delete.UpperBounds) is not { } upper || upper.AsSpan().SequenceCompareTo(path) >= 0);
    }

    private static byte[]? PathBound((int Id, byte[] Value)[] bounds)
    {
        foreach ((int id, byte[] value) in bounds)
            if (id == FilePathId) return value;
        return null;
    }

    /// <summary>The rows as batches of at most <see cref="BatchRows"/> rows: each data file's path repeated, its positions.</summary>
    private static IEnumerable<RecordBatch> Batches(DeletedRows[] rows)
    {
        foreach (DeletedRows deleted in rows)
        {
            int total = deleted.Count;
            for (int start = 0; start < total; start += BatchRows)
            {
                int length = Math.Min(BatchRows, total - start);
                IArrowArray paths = ConstantArrays.String(deleted.DataFile, length, view: false);
                IArrowArray positions;
                try
                {
                    using var builder = new NativeFixedWidthBuilder<long>(Int64Type.Default);
                    deleted.Positions.Slice(start, length).CopyTo(builder.AppendSlots(length));
                    positions = builder.ExportArray();
                }
                catch
                {
                    paths.Dispose();
                    throw;
                }
                yield return new RecordBatch(Arrow, [paths, positions], length);
            }
        }
    }
}
