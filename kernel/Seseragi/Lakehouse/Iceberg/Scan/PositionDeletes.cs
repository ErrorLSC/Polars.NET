using System.Buffers.Binary;
using System.IO.Hashing;
using Apache.Arrow;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// The rows of data files that position deletes remove: position delete files (Parquet, <c>file_path</c> and
/// <c>pos</c>; each read once and kept by data file) and deletion vectors (a <c>deletion-vector-v1</c> blob of a
/// Puffin file: its length and magic, a portable 64-bit Roaring bitmap, its CRC-32). Delete files are read from the
/// store the data files are read from (null: the local file system), at the paths <c>resolve</c> gives their table
/// paths; the <c>file_path</c> they hold is the data file's table path, as the manifests name it.
/// </summary>
internal sealed class PositionDeletes(IFileStore? store, Func<string, string> resolve)
{
    private readonly IFileStore _store = store ?? new LocalFileStore();

    /// <summary>The magic number of a deletion vector blob.</summary>
    private static ReadOnlySpan<byte> Magic => [0xD1, 0xD3, 0x39, 0x64];

    // Per position delete file read: the positions it deletes by data file path.
    private readonly Dictionary<string, Dictionary<string, List<long>>> _files = new(StringComparer.Ordinal);

    /// <summary>The rows of the task's data file that are kept (null: every row), its position deletes and deletion vector applied.</summary>
    /// <exception cref="IcebergException">A delete file cannot be read or is not valid.</exception>
    public RowRanges? Kept(ScanTask task)
    {
        long rows = task.File.RecordCount;
        RowRanges? deleted = null;
        if (task.DeletionVector is { } vector)
        {
            using RoaringBitmap64 bitmap = ReadVector(vector);
            List<(long, long)> ranges = [];
            foreach (var range in bitmap.Ranges) ranges.Add(range);
            deleted = RowRanges.Of([.. ranges]);
        }
        foreach (ContentFile file in task.PositionDeletes)
        {
            if (!Positions(file).TryGetValue(task.File.FilePath, out List<long>? positions)) continue;
            RowRanges these = RowRanges.FromIndices(System.Runtime.InteropServices.CollectionsMarshal.AsSpan(positions));
            deleted = deleted is null ? these : deleted.Union(these);
        }
        return deleted is null || deleted.IsEmpty ? null : deleted.Complement(rows);
    }

    /// <summary>A position delete file's positions by data file (read on first use).</summary>
    private Dictionary<string, List<long>> Positions(ContentFile file)
    {
        lock (_files)
        {
            if (_files.TryGetValue(file.FilePath, out var known)) return known;
        }
        IRandomAccess? source = null;
        Dictionary<string, List<long>> byFile;
        try
        {
            source = Open(file);
            byFile = Read(source, file);
        }
        catch (Exception e) when (e is IOException or ArgumentException)
        {
            throw new IcebergException($"The position delete file '{file.FilePath}' cannot be read: {e.Message}", e);
        }
        finally
        {
            Close(source);
        }
        lock (_files) _files[file.FilePath] = byFile;
        return byFile;
    }

    /// <summary>A position delete file's positions by data file (in the file's order), read from <paramref name="source"/>.</summary>
    /// <exception cref="IcebergException">The file is not Parquet, Avro or ORC, or cannot be read.</exception>
    internal static Dictionary<string, List<long>> Read(IRandomAccess source, ContentFile file)
    {
        bool avro = TableScan.IsAvro(file), orc = TableScan.IsOrc(file);
        if (!avro && !orc && !file.FileFormat.Equals("PARQUET", StringComparison.OrdinalIgnoreCase))
            throw new IcebergException($"The position delete file '{file.FilePath}' is {file.FileFormat}: this kernel reads Parquet, Avro and ORC delete files.");
        Dictionary<string, List<long>> byFile = new(StringComparer.Ordinal);
        try
        {
            foreach (RecordBatch batch in avro ? AvroRows(source) : orc ? OrcRows(source) : ParquetRows(source))
            {
                using (batch)
                {
                    var paths = (StringArray)batch.Column(0);
                    var positions = (Int64Array)batch.Column(1);
                    for (int r = 0; r < batch.Length; r++)
                    {
                        string path = paths.GetString(r) ?? throw new IcebergException($"The position delete file '{file.FilePath}' has a null file_path.");
                        long pos = positions.GetValue(r) ?? throw new IcebergException($"The position delete file '{file.FilePath}' has a null pos.");
                        (byFile.TryGetValue(path, out var list) ? list : byFile[path] = []).Add(pos);
                    }
                }
            }
        }
        catch (Exception e) when (e is ParquetFormatException or AvroFormatException or OrcFormatException or ArgumentException or IOException)
        {
            throw new IcebergException($"The position delete file '{file.FilePath}' cannot be read: {e.Message}", e);
        }
        return byFile;

        static IEnumerable<RecordBatch> ParquetRows(IRandomAccess source)
        {
            using ParquetFile parquet = ParquetFile.Open(source);
            using ParquetReader reader = parquet.OpenReader(new ParquetReadOptions { Columns = ["file_path", "pos"], ViewTypes = false, MaxDegreeOfParallelism = 1 });
            foreach (RecordBatch batch in reader.ReadBatches()) yield return batch;
        }

        // The spec names the columns (ids 2147483546, 2147483545): read by name.
        static IEnumerable<RecordBatch> AvroRows(IRandomAccess source)
        {
            using AvroReader reader = AvroReader.Open(new RandomAccessStream(source, 0), new AvroReadOptions { Columns = ["file_path", "pos"] });
            foreach (RecordBatch batch in reader.ReadBatches()) yield return batch;
        }

        static IEnumerable<RecordBatch> OrcRows(IRandomAccess source)
        {
            using OrcFile orc = OrcFile.Open(source);
            using OrcReader reader = orc.OpenReader(new OrcReadOptions { Columns = ["file_path", "pos"], MaxDegreeOfParallelism = 1 });
            foreach (RecordBatch batch in reader.ReadBatches()) yield return batch;
        }
    }

    /// <summary>The deleted rows of a deletion vector, its blob checked (length, magic, CRC-32).</summary>
    internal RoaringBitmap64 ReadVector(ContentFile vector)
    {
        IRandomAccess? source = null;
        try
        {
            source = Open(vector);
            return ReadVector(source, vector);
        }
        catch (FileNotFoundException)
        {
            throw new IcebergException($"{Where(vector)}: the Puffin file does not exist.");
        }
        finally
        {
            Close(source);
        }
    }

    private static string Where(ContentFile vector) => $"The deletion vector of '{vector.ReferencedDataFile}' in '{vector.FilePath}'";

    /// <summary>The deleted rows of a deletion vector read from its Puffin file <paramref name="source"/>, its blob checked (length, magic, CRC-32).</summary>
    /// <exception cref="IcebergException">The blob cannot be read or is not valid.</exception>
    internal static RoaringBitmap64 ReadVector(IRandomAccess source, ContentFile vector)
    {
        string where = Where(vector);
        long offset = vector.ContentOffset ?? throw new IcebergException($"{where} has no content offset.");
        long size = vector.ContentSizeInBytes ?? throw new IcebergException($"{where} has no content size.");
        if (size is < 12 or > int.MaxValue) throw new IcebergException($"{where} has a content size of {size} bytes, which no vector has.");
        using var buffer = new NativeBufferWriter((int)size);
        Span<byte> blob = buffer.GetSpan((int)size)[..(int)size];
        int read;
        try
        {
            read = offset + size > source.Length ? -1 : source.ReadAt(offset, blob);
        }
        catch (FileNotFoundException)
        {
            throw new IcebergException($"{where}: the Puffin file does not exist.");
        }
        catch (IOException e)
        {
            throw new IcebergException($"{where} cannot be read: {e.Message}", e);
        }
        if (read < size) throw new IcebergException($"{where}: the Puffin file ends before the vector does.");
        // The length of the magic and the vector (big-endian), the magic, the vector, the CRC-32 of magic and vector (big-endian).
        int length = BinaryPrimitives.ReadInt32BigEndian(blob);
        if (length != size - 8) throw new IcebergException($"{where}: the blob's length field ({length}) does not match its size ({size} bytes).");
        ReadOnlySpan<byte> body = blob.Slice(4, length);
        if (!body[..4].SequenceEqual(Magic)) throw new IcebergException($"{where} does not start with the magic number of deletion-vector-v1.");
        if (Crc32.HashToUInt32(body) != BinaryPrimitives.ReadUInt32BigEndian(blob[(4 + length)..]))
            throw new IcebergException($"{where} fails its checksum.");
        try
        {
            return RoaringBitmap64.Deserialize(body[4..]);
        }
        catch (Exception e) when (e is FormatException or InvalidDataException or ArgumentException)
        {
            throw new IcebergException($"{where} is not a valid Roaring bitmap: {e.Message}", e);
        }
    }

    /// <summary>Opens a delete file at its size from the manifest.</summary>
    private IRandomAccess Open(ContentFile file) => DualMode.Sync(_store.OpenAsync(new StoredFile(resolve(file.FilePath), file.FileSizeInBytes)));

    private static void Close(IRandomAccess? source)
    {
        if (source is IAsyncDisposable asyncDisposable) asyncDisposable.DisposeAsync().AsTask().GetAwaiter().GetResult();
        else (source as IDisposable)?.Dispose();
    }
}
