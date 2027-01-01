using System.Runtime.InteropServices;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// The delete files written for the rows a change deletes, as the table takes them: position delete files (format
/// version 2, in the table's delete format) or deletion vectors (3).
/// </summary>
/// <param name="Files">The delete files written.</param>
/// <param name="Replaced">The delete files whose rows they hold again, and which go (<see cref="DeletionVectorFiles.Key"/>).</param>
/// <param name="DataFiles">The data files they delete rows of (paths as the manifests name them).</param>
internal sealed record DeletedRowFiles(IReadOnlyList<ContentFile> Files, IReadOnlySet<string> Replaced, IReadOnlySet<string> DataFiles)
{
    /// <summary>
    /// Writes the delete files of <paramref name="rows"/>, each of its data file's partition spec and partition: one per
    /// data file, holding again the rows of each delete file of that data file alone, which it replaces; or one per
    /// partition (<c>write.delete.granularity</c> <c>partition</c>, nothing replaced). Those of a table of format version
    /// 3 are deletion vectors. The files written are removed when this throws.
    /// </summary>
    /// <param name="m">The table's metadata.</param>
    /// <param name="files">The storage of the table's files, rooted at <see cref="TableLocations.Root"/>.</param>
    /// <param name="locations">Where the table's new files go.</param>
    /// <param name="reading">The storage and the path a file of the table is read by, from its full location (opened in the mode given).</param>
    /// <param name="table">The table, as messages name it.</param>
    /// <param name="tasks">The data files with the deletes that apply to them, by path: at least those of <paramref name="rows"/>.</param>
    /// <param name="rows">The rows deleted, by their data file's path; the rows of replaced delete files are added to them.</param>
    /// <param name="async">Whether to run asynchronously. (The delete files replaced are read on the calling thread in either mode, as a scan reads them.)</param>
    /// <param name="cancellationToken">Cancels the writing.</param>
    /// <exception cref="IcebergException">A delete file cannot be read, or a property names no format, codec or granularity.</exception>
    public static async ValueTask<DeletedRowFiles> WriteAsync(TableMetadata m, IWritableFileSystem files, TableLocations locations,
        Func<string, bool, CancellationToken, ValueTask<(IFileSystem FileSystem, string Path)>> reading, string table,
        IReadOnlyDictionary<string, ScanTask> tasks, DeletedRowsByFile rows, bool async, CancellationToken cancellationToken)
    {
        HashSet<string> dataFiles = rows.Keys.ToHashSet(StringComparer.Ordinal), replaced = new(StringComparer.Ordinal);
        if (m.FormatVersion >= 3) return new(await VectorsAsync().ConfigureAwait(false), replaced, dataFiles);

        PositionDeleteFormat format = WriteSettings.DeleteFormat(m.Properties, $"The table at {table}");
        string writeId = Guid.NewGuid().ToString();
        List<ContentFile> written = [];
        try
        {
            if (IsByPartition(m, table))
            {
                foreach (IGrouping<(int, string), ScanTask> partition in rows.Keys.Select(path => tasks[path])
                             .GroupBy(static t => (t.File.SpecId, PartitionTuples.TupleKey(t.File.Partition))))
                    await WriteFileAsync(partition.First().File, [.. partition.Select(t => rows[t.File.FilePath])]).ConfigureAwait(false);
            }
            else
            {
                foreach ((string path, DeletedRows deleted) in rows)
                {
                    // The delete files of this data file alone: their rows are held again by the new one, which replaces them.
                    foreach (ContentFile delete in tasks[path].PositionDeletes.Where(d => PositionDeleteScope.ScopedTo(d, path)))
                    {
                        await AddRowsAsync(delete, path, deleted).ConfigureAwait(false);
                        replaced.Add(DeletionVectorFiles.Key(delete));
                    }
                    await WriteFileAsync(tasks[path].File, [deleted]).ConfigureAwait(false);
                }
            }
            return new(written, replaced, dataFiles);
        }
        catch
        {
            foreach (ContentFile file in written) await files.DeleteAsync(locations.Relative(file.FilePath), async, CancellationToken.None).ConfigureAwait(false);
            throw;
        }

        // One position delete file of rows of data files of one partition.
        async ValueTask WriteFileAsync(ContentFile dataFile, IReadOnlyList<DeletedRows> deleted)
        {
            string? partitionPath = dataFile.Partition.Length == 0 ? null : PartitionKeys.PathOf(m.Spec(dataFile.SpecId), m, dataFile.Partition);
            string at = locations.DataFile(partitionPath, $"00000-0-{writeId}-{written.Count + 1:D5}-deletes{format.Format.Extension()}");
            written.Add(await PositionDeleteFiles.WriteAsync(files, locations.Relative(at), at, format, deleted, dataFile.SpecId, dataFile.Partition, async, cancellationToken)
                .ConfigureAwait(false));
        }

        // The rows a position delete file deletes of a data file, added to those deleted now.
        async ValueTask AddRowsAsync(ContentFile delete, string dataFile, DeletedRows into)
        {
            using FileSystemRandomAccess source = await OpenAsync(delete).ConfigureAwait(false);
            if (PositionDeletes.Read(source, delete).TryGetValue(dataFile, out List<long>? old)) into.Add(CollectionsMarshal.AsSpan(old));
        }

        async ValueTask<FileSystemRandomAccess> OpenAsync(ContentFile file)
        {
            (IFileSystem store, string at) = await reading(file.FilePath, async, cancellationToken).ConfigureAwait(false);
            return new(store, at, file.FileSizeInBytes);
        }

        // One Puffin file (as Spark's, whatever the granularity), a vector per data file holding every row deleted in it: those
        // deleted now and those deleted before (its vector's, else every position delete file's of its partition that deletes
        // rows of it, as readers then read the vector alone). The vector it had and the position delete files of it alone are
        // replaced; position delete files of several data files stay, as Java leaves them.
        async ValueTask<List<ContentFile>> VectorsAsync()
        {
            List<DeletionVectorFiles.Vector> vectors = [];
            try
            {
                foreach ((string path, DeletedRows deleted) in rows)
                {
                    ScanTask task = tasks[path];
                    foreach (ContentFile delete in task.PositionDeletes)
                    {
                        await AddRowsAsync(delete, path, deleted).ConfigureAwait(false);
                        if (PositionDeleteScope.ScopedTo(delete, path)) replaced.Add(DeletionVectorFiles.Key(delete));
                    }
                    RoaringBitmap64 all = RoaringBitmap64.FromSorted(deleted.Positions);
                    if (task.DeletionVector is { } vector)
                    {
                        using RoaringBitmap64 now = all;
                        using FileSystemRandomAccess source = await OpenAsync(vector).ConfigureAwait(false);
                        using RoaringBitmap64 before = PositionDeletes.ReadVector(source, vector);
                        all = now.Union(before);
                        replaced.Add(DeletionVectorFiles.Key(vector));
                    }
                    vectors.Add(new(task.File, all));
                }
                string puffin = locations.DataFile(null, $"00000-0-{Guid.NewGuid()}-00001-deletes.puffin");
                return await DeletionVectorFiles.WriteAsync(files, locations.Relative(puffin), puffin, vectors, async, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                foreach (DeletionVectorFiles.Vector v in vectors) v.Rows.Dispose();
            }
        }
    }

    /// <summary>
    /// Whether the table's position delete files each hold the rows of one partition (<c>write.delete.granularity</c>
    /// <c>partition</c>) rather than of one data file (<c>file</c>, the default as Spark writes them).
    /// </summary>
    /// <exception cref="IcebergException">The property names neither granularity.</exception>
    private static bool IsByPartition(TableMetadata m, string table)
    {
        if (!m.Properties.TryGetValue("write.delete.granularity", out string? granularity)) return false;
        return granularity.Trim().ToLowerInvariant() switch
        {
            "file" => false,
            "partition" => true,
            _ => throw new IcebergException($"The table at {table} has write.delete.granularity '{granularity}', which is no delete granularity: "
                                            + "set it to file or partition."),
        };
    }
}
