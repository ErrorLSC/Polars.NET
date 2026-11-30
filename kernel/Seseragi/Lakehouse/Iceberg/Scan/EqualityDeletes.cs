using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Grouping;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// The rows equality deletes remove (the spec's "Equality Delete Files"): a data row is deleted when its values equal
/// all delete columns of a row of a delete file that applies to its data file, a null equal to a null. The delete files
/// are read in the scan's schema (columns by id, the types the data rows are read in); their keys are kept per set of
/// equality ids in a <see cref="KeyGroups"/>, which the data rows probe. A data file's exclusion is shared by the files
/// with the same delete files. Holds native memory: dispose it after the read.
/// </summary>
internal sealed class EqualityDeletes(TableScan scan, IFileStore? store, Func<string, string> resolve) : IDisposable
{
    private readonly Dictionary<string, EqualityExclusion> _byFiles = new(StringComparer.Ordinal);
    private readonly List<KeyGroups> _owned = [];

    /// <summary>The rows the task's data file leaves out by its equality deletes; null when none applies.</summary>
    /// <exception cref="IcebergException">A delete file cannot be read, or deletes by a column the scan's schema lacks.</exception>
    public RowExclusion? For(ScanTask task)
    {
        if (task.EqualityDeletes.Count == 0) return null;
        string key = string.Join('\n', task.EqualityDeletes.Select(d => d.FilePath).Order(StringComparer.Ordinal));
        if (_byFiles.TryGetValue(key, out EqualityExclusion? known)) return known;

        // One key set per set of equality ids, over the union of their key columns.
        List<string[]> paths = [];
        List<(int[] Columns, KeyGroups Keys)> sets = [];
        foreach (var group in task.EqualityDeletes.GroupBy(d => string.Join(',', d.EqualityIds ?? [])))
        {
            int[] ids = group.First().EqualityIds is { Length: > 0 } given
                ? given
                : throw new IcebergException($"The equality delete file '{group.First().FilePath}' names no equality columns.");
            string[][] keyPaths = [.. ids.Select(id => PathOf(id, group.First()))];
            int[] columns = new int[keyPaths.Length];
            for (int k = 0; k < keyPaths.Length; k++)
            {
                int at = paths.FindIndex(p => p.AsSpan().SequenceEqual(keyPaths[k]));
                if (at < 0)
                {
                    at = paths.Count;
                    paths.Add(keyPaths[k]);
                }
                columns[k] = at;
            }
            var keys = new KeyGroups(ids.Length);
            _owned.Add(keys);
            foreach (ContentFile file in group) Collect(file, keyPaths, keys);
            sets.Add((columns, keys));
        }
        var exclusion = new EqualityExclusion([.. paths], [.. sets]);
        _byFiles[key] = exclusion;
        return exclusion;
    }

    /// <summary>The names from the top down to field <paramref name="id"/> in the scan's schema (through structs).</summary>
    private string[] PathOf(int id, ContentFile file)
    {
        if (Path(scan.Schema.Struct, id) is { } path) return path;
        throw new IcebergException($"The equality delete file '{file.FilePath}' deletes by field {id}, which the table's schema read no longer has (a column "
                                   + "dropped after the deletes were written): this kernel cannot apply such deletes. Rewrite the table's data files (compaction) "
                                   + "so that no equality delete applies, or read a snapshot whose schema has the column.");

        static string[]? Path(IcebergStruct s, int id)
        {
            foreach (IcebergField f in s.Fields)
            {
                if (f.Id == id) return [f.Name];
                if (f.Type is IcebergStruct nested && Path(nested, id) is { } below) return [f.Name, .. below];
            }
            return null;
        }
    }

    /// <summary>The key values of a delete file's rows, added to <paramref name="keys"/>.</summary>
    private void Collect(ContentFile file, string[][] keyPaths, KeyGroups keys)
    {
        bool avro = TableScan.IsAvro(file);
        if (!avro && !file.FileFormat.Equals("PARQUET", StringComparison.OrdinalIgnoreCase))
            throw new IcebergException($"The equality delete file '{file.FilePath}' is {file.FileFormat}: this kernel reads Parquet and Avro delete files.");
        string[] roots = [.. keyPaths.Select(p => p[0]).Distinct()];
        try
        {
            using var ids = new NativeArray<int>(0);
            foreach (RecordBatch batch in avro ? AvroRows() : ParquetRows())
            {
                using (batch)
                {
                    IArrowArray[] values = [.. keyPaths.Select(p => Descend(batch.Column(p[0]), p))];
                    ids.Reserve(batch.Length);
                    using var groups = new NativeArray<int>(batch.Length);
                    using var first = new NativeArray<int>(batch.Length);
                    groups.Reserve(batch.Length);
                    first.Reserve(batch.Length);
                    keys.Assign(values, ids.AsSpan(0, batch.Length), groups.AsSpan(0, batch.Length), first.AsSpan(0, batch.Length));
                }
            }
        }
        catch (Exception e) when (e is ParquetFormatException or AvroFormatException or ArgumentException or IOException)
        {
            throw new IcebergException($"The equality delete file '{file.FilePath}' cannot be read: {e.Message}", e);
        }

        // The key columns as the data files' are read (by field id, the table's types).
        IEnumerable<RecordBatch> ParquetRows()
        {
            using ParquetDataset dataset = ParquetDataset.Open([new ParquetDatasetFile(resolve(file.FilePath), file.FileSizeInBytes)], scan.DatasetOptions(store));
            using ParquetDatasetReader reader = dataset.OpenReader(TableScan.ReadOptions(new ParquetReadOptions { Columns = roots, MaxDegreeOfParallelism = 1 }));
            foreach (RecordBatch batch in reader.ReadBatches()) yield return batch;
        }

        IEnumerable<RecordBatch> AvroRows()
        {
            using AvroDataset dataset = AvroDataset.Open([new AvroDatasetFile(resolve(file.FilePath), file.FileSizeInBytes)], scan.AvroDatasetOptions(store));
            using AvroDatasetReader reader = dataset.OpenReader(new AvroReadOptions { Columns = roots });
            foreach (RecordBatch batch in reader.ReadBatches()) yield return batch;
        }
    }

    /// <summary>The struct field a key path names below its column.</summary>
    internal static IArrowArray Descend(IArrowArray column, string[] path)
    {
        IArrowArray current = column;
        for (int i = 1; i < path.Length; i++)
        {
            var parent = (StructArray)current;
            current = parent.Fields[((StructType)parent.Data.DataType).GetFieldIndex(path[i])];
        }
        return current;
    }

    public void Dispose()
    {
        foreach (KeyGroups keys in _owned) keys.Dispose();
        _owned.Clear();
        _byFiles.Clear();
    }

    /// <summary>A data file's rows left out by key: those whose keys any of its delete key sets holds.</summary>
    private sealed class EqualityExclusion(string[][] keys, (int[] Columns, KeyGroups Keys)[] sets) : RowExclusion(keys)
    {
        private readonly object _lock = new(); // KeyGroups probes are not thread-safe; files are read side by side

        public override void Exclude(IReadOnlyList<IArrowArray> keys, int length, Span<ulong> keep)
        {
            if (length == 0) return;
            using var found = new NativeArray<int>(length);
            found.Reserve(length);
            Span<int> groups = found.AsSpan(0, length);
            foreach (var (columns, set) in sets)
            {
                IArrowArray[] arrays = [.. columns.Select(c => keys[c])];
                lock (_lock)
                {
                    if (set.Find(arrays, nullsEqual: true, groups) == 0) continue;
                }
                for (int row = 0; row < length; row++)
                {
                    if (groups[row] >= 0) keep[row >> 6] &= ~(1UL << (row & 63));
                }
            }
        }
    }
}
