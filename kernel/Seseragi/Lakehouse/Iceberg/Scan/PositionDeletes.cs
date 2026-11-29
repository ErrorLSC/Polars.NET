using System.Buffers.Binary;
using System.IO.Hashing;
using Apache.Arrow;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// The rows of data files that position deletes remove: position delete files (Parquet, <c>file_path</c> and
/// <c>pos</c>; each read once and kept by data file) and deletion vectors (a <c>deletion-vector-v1</c> blob of a
/// Puffin file: its length and magic, a portable 64-bit Roaring bitmap, its CRC-32).
/// </summary>
internal sealed class PositionDeletes(IFileSystem fileSystem)
{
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
        if (!file.FileFormat.Equals("PARQUET", StringComparison.OrdinalIgnoreCase))
            throw new IcebergException($"The position delete file '{file.FilePath}' is {file.FileFormat}: this kernel reads Parquet delete files.");
        Dictionary<string, List<long>> byFile = new(StringComparer.Ordinal);
        try
        {
            using ParquetFile parquet = ParquetFile.Open(new FileSystemRandomAccess(fileSystem, file.FilePath, file.FileSizeInBytes));
            using ParquetReader reader = parquet.OpenReader(new ParquetReadOptions { Columns = ["file_path", "pos"], ViewTypes = false, MaxDegreeOfParallelism = 1 });
            foreach (RecordBatch batch in reader.ReadBatches())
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
        catch (Exception e) when (e is ParquetFormatException or ArgumentException or IOException)
        {
            throw new IcebergException($"The position delete file '{file.FilePath}' cannot be read: {e.Message}", e);
        }
        lock (_files) _files[file.FilePath] = byFile;
        return byFile;
    }

    /// <summary>The deleted rows of a deletion vector, its blob checked (length, magic, CRC-32).</summary>
    internal RoaringBitmap64 ReadVector(ContentFile vector)
    {
        string where = $"The deletion vector of '{vector.ReferencedDataFile}' in '{vector.FilePath}'";
        long offset = vector.ContentOffset ?? throw new IcebergException($"{where} has no content offset.");
        long size = vector.ContentSizeInBytes ?? throw new IcebergException($"{where} has no content size.");
        if (size is < 12 or > int.MaxValue) throw new IcebergException($"{where} has a content size of {size} bytes, which no vector has.");
        using var buffer = new NativeBufferWriter((int)size);
        Span<byte> blob = buffer.GetSpan((int)size)[..(int)size];
        int read = fileSystem.ReadRange(vector.FilePath, offset, blob);
        if (read < 0) throw new IcebergException($"{where}: the Puffin file does not exist.");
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
}
