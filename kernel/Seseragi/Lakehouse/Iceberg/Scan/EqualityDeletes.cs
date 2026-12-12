using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Grouping;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// The rows equality deletes remove (the spec's "Equality Delete Files"): a data row is deleted when its values equal
/// all delete columns of a row of a delete file that applies to its data file, a null equal to a null; a key below a
/// struct is null where a struct above it is (the spec: "if a parent struct column is null it implies the leaf column is
/// null"; Java's library is not consistent there). The delete files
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

        // One key set per set of equality ids, over the union of their key columns (and the top-level structs of the
        // nested ones: their nulls are read from them).
        List<string[]> paths = [];
        List<(int[] Columns, int[] Roots, string[][] Paths, KeyGroups Keys)> sets = [];
        foreach (var group in task.EqualityDeletes.GroupBy(d => string.Join(',', d.EqualityIds ?? [])))
        {
            int[] ids = group.First().EqualityIds is { Length: > 0 } given
                ? given
                : throw new IcebergException($"The equality delete file '{group.First().FilePath}' names no equality columns.");
            string[][] keyPaths = [.. ids.Select(id => PathOf(id, group.First()))];
            int[] columns = [.. keyPaths.Select(Index)];
            int[] roots = [.. keyPaths.Select(p => p.Length > 1 ? Index([p[0]]) : -1)];
            var keys = new KeyGroups(ids.Length);
            _owned.Add(keys);
            foreach (ContentFile file in group) Collect(file, keyPaths, keys);
            sets.Add((columns, roots, keyPaths, keys));
        }
        var exclusion = new EqualityExclusion([.. paths], [.. sets]);
        _byFiles[key] = exclusion;
        return exclusion;

        int Index(string[] path)
        {
            int at = paths.FindIndex(p => p.AsSpan().SequenceEqual(path));
            if (at >= 0) return at;
            paths.Add(path);
            return paths.Count - 1;
        }
    }

    /// <summary>
    /// The values of the key <paramref name="path"/> names below its top-level column <paramref name="root"/>, null where
    /// a struct above it is; <paramref name="owned"/> when a new array was made (the caller disposes it).
    /// </summary>
    internal static IArrowArray Key(IArrowArray root, string[] path, out bool owned)
    {
        List<IArrowArray> ancestors = [];
        IArrowArray current = root;
        for (int i = 1; i < path.Length; i++)
        {
            ancestors.Add(current);
            var parent = (StructArray)current;
            current = parent.Fields[((StructType)parent.Data.DataType).GetFieldIndex(path[i])];
        }
        return Kaminari.Sazanami.Arrow.Compute.ArrowNulls.NullWhereAncestorsNull(current, ancestors, out owned);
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
        bool avro = TableScan.IsAvro(file), orc = TableScan.IsOrc(file);
        if (!avro && !orc && !file.FileFormat.Equals("PARQUET", StringComparison.OrdinalIgnoreCase))
            throw new IcebergException($"The equality delete file '{file.FilePath}' is {file.FileFormat}: this kernel reads Parquet, Avro and ORC delete files.");
        string[] roots = [.. keyPaths.Select(p => p[0]).Distinct()];
        try
        {
            using var ids = new NativeArray<int>(0);
            foreach (RecordBatch batch in avro ? AvroRows() : orc ? OrcRows() : ParquetRows())
            {
                using (batch)
                {
                    List<IArrowArray> made = [];
                    try
                    {
                        IArrowArray[] values = [.. keyPaths.Select(p => Made(Key(batch.Column(p[0]), p, out bool owned), owned, made))];
                        ids.Reserve(batch.Length);
                        using var groups = new NativeArray<int>(batch.Length);
                        using var first = new NativeArray<int>(batch.Length);
                        groups.Reserve(batch.Length);
                        first.Reserve(batch.Length);
                        keys.Assign(values, ids.AsSpan(0, batch.Length), groups.AsSpan(0, batch.Length), first.AsSpan(0, batch.Length));
                    }
                    finally
                    {
                        foreach (IArrowArray array in made) array.Dispose();
                    }
                }
            }
        }
        catch (Exception e) when (e is ParquetFormatException or AvroFormatException or OrcFormatException or ArgumentException or IOException)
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

        IEnumerable<RecordBatch> OrcRows()
        {
            using OrcDataset dataset = OrcDataset.Open([new OrcDatasetFile(resolve(file.FilePath), file.FileSizeInBytes)], scan.OrcDatasetOptions(store));
            using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Columns = roots, MaxDegreeOfParallelism = 1 });
            foreach (RecordBatch batch in reader.ReadBatches()) yield return batch;
        }
    }

    public void Dispose()
    {
        foreach (KeyGroups keys in _owned) keys.Dispose();
        _owned.Clear();
        _byFiles.Clear();
    }

    /// <summary>An array, kept in <paramref name="made"/> when <paramref name="owned"/> (to be disposed).</summary>
    private static IArrowArray Made(IArrowArray array, bool owned, List<IArrowArray> made)
    {
        if (owned) made.Add(array);
        return array;
    }

    /// <summary>A data file's rows left out by key: those whose keys any of its delete key sets holds.</summary>
    private sealed class EqualityExclusion(string[][] keys, (int[] Columns, int[] Roots, string[][] Paths, KeyGroups Keys)[] sets) : RowExclusion(keys)
    {
        private readonly object _lock = new(); // KeyGroups probes are not thread-safe; files are read side by side

        public override void Exclude(IReadOnlyList<IArrowArray> keys, int length, Span<ulong> keep)
        {
            if (length == 0) return;
            using var found = new NativeArray<int>(length);
            found.Reserve(length);
            Span<int> groups = found.AsSpan(0, length);
            foreach (var (columns, roots, paths, set) in sets)
            {
                List<IArrowArray> made = [];
                IArrowArray[] arrays = [.. columns.Select((c, k) => roots[k] < 0 ? keys[c] : Made(Key(keys[roots[k]], paths[k], out bool owned), owned, made))];
                try
                {
                    lock (_lock)
                    {
                        if (set.Find(arrays, nullsEqual: true, groups) == 0) continue;
                    }
                }
                finally
                {
                    foreach (IArrowArray array in made) array.Dispose();
                }
                for (int row = 0; row < length; row++)
                {
                    if (groups[row] >= 0) keep[row >> 6] &= ~(1UL << (row & 63));
                }
            }
        }
    }
}
