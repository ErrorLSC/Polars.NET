using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;
using StructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;

namespace Kaminari.Seseragi.Lakehouse.Delta.Scan;

/// <summary>
/// A table at one version as one dataset of Parquet files, under the table's own names: partition columns hold the values the log gives each file, files written before a
/// column was added read nulls for it, those from before a type was widened are converted, mapped columns are found by their ids or physical names at any depth, and rows that a
/// deletion vector marks are left out (it is read as the file it is of is opened). Nothing is read to make it.
/// </summary>
internal sealed class DeltaScan
{
    private readonly Dictionary<string, IArrowType> _own; // the types the table has its columns in
    private readonly IFileSystem _fileSystem;

    private DeltaScan(IFileSystem fileSystem, Snapshot snapshot, ParquetDataset dataset, Apache.Arrow.Schema columns, LogStatistics statistics)
    {
        _fileSystem = fileSystem;
        Snapshot = snapshot;
        Dataset = dataset;
        Columns = columns;
        Statistics = statistics;
        _own = columns.FieldsList.ToDictionary(static f => f.Name, static f => f.DataType, StringComparer.Ordinal);
    }

    /// <summary>The table's version.</summary>
    public Snapshot Snapshot { get; }

    /// <summary>Its files. (The dataset has the partition columns behind the others.)</summary>
    public ParquetDataset Dataset { get; }

    /// <summary>Its columns in their order, in the table's types.</summary>
    public Apache.Arrow.Schema Columns { get; }

    /// <summary>What its log tells of its rows.</summary>
    public LogStatistics Statistics { get; }

    /// <summary>Whether rows of some file are left out.</summary>
    public bool HasDeletedRows => field || (field = _isPart || Snapshot.Files.Any(static f => f.DeletionVector is not null));

    private bool _isPart; // (of some rows of its files)

    /// <summary>Whether the files have the columns under the names, and in the types, the table has them: what their footers say is then of the table's columns.</summary>
    public bool IsAsInFiles => Snapshot.ColumnMappingMode == ColumnMappingMode.None && Snapshot.Schema.Fields.All(static f => SchemaEvolution.TypeChanges(f) is { Count: 0 });

    /// <param name="fileSystem">The table's storage, for its deletion vectors.</param>
    /// <param name="store">The store its files are read from.</param>
    /// <param name="root">The location their paths are relative to.</param>
    /// <param name="snapshot">The table.</param>
    /// <param name="typeOfPartition">The type a partition column is read in, which holds all the values of the table's; null: the table's.</param>
    /// <param name="places">The names of two columns more, behind the table's: the file each row is in, by its index among the snapshot's (INT32), and its number there from 0, deleted rows counted (INT64). Null: none.</param>
    /// <exception cref="NotSupportedException">A column is of a type that is not read.</exception>
    /// <exception cref="DeltaException">The log gives a file a partition value that is none of its column's type.</exception>
    public static DeltaScan Of(IFileSystem fileSystem, IFileStore store, string root, Snapshot snapshot, Func<Field, IArrowType>? typeOfPartition = null, (string File, string Row)? places = null)
    {
        StructType table = snapshot.Schema;
        Apache.Arrow.Schema columns = new([.. table.Fields.Select(f => new Field(f.Name, TypeOf(f), true))], null);
        StructField[] partitions = [.. table.Fields.Where(f => snapshot.PartitionColumns.Contains(f.Name))];
        Field[] inFiles = [.. columns.FieldsList.Where(f => !snapshot.PartitionColumns.Contains(f.Name))];
        if (inFiles.Length == 0) throw new DeltaException($"The Delta table at '{root}' has no column but those it is partitioned by.");
        bool isMapped = snapshot.ColumnMappingMode != ColumnMappingMode.None;
        ParquetDatasetFile[] files = [.. snapshot.Files.Select(FileOf)];
        // (A file's index is a value of all its rows, as those it is partitioned by.)
        Field[] given = [.. partitions.Select(p => columns.GetFieldByName(p.Name)).Select(f => new Field(f.Name, typeOfPartition?.Invoke(f) ?? f.DataType, true)), .. places is { } placed ? (Field[])[new(placed.File, Int32Type.Default, false)] : []];
        ParquetDatasetOptions options = new()
        {
            Store = store,
            Schema = Identified(new(inFiles, null), snapshot),
            PartitionSchema = given.Length == 0 ? null : new(given, null),
            FileRowIndexColumn = places?.Row,
            Partitioning = HivePartitioning.Off,
            FieldMatching = isMapped ? ParquetFieldMatching.ByFieldId : ParquetFieldMatching.ByName,
            NameMapping = isMapped ? DeltaArrow.NamesInFiles(table) : null,
            IdsByName = snapshot.ColumnMappingMode == ColumnMappingMode.Name,
            AllowMissingColumns = true,
            AllowLossyCasts = true,
            Given = [],
        };
        return new(fileSystem, snapshot, ParquetDataset.OfTable(store, files, options), columns, new(snapshot));

        IArrowType TypeOf(StructField field) => DeltaArrow.TypeOf(field.Type)
            ?? throw new NotSupportedException($"The column '{field.Name}' of the Delta table at '{root}' is of the type {field.Type}, which queries do not read yet.");

        ParquetDatasetFile FileOf(AddAction file, int index)
        {
            string path = file.DecodedPath;
            Dictionary<string, object?>? values = null;
            if (partitions.Length > 0)
            {
                Dictionary<string, string?> logged = snapshot.PartitionValuesOf(file);
                values = partitions.ToDictionary(static p => p.Name, p => PartitionObjects.Of(logged[p.Name], p, path), StringComparer.Ordinal);
            }
            if (places is { } placed) (values ??= new(StringComparer.Ordinal)).Add(placed.File, index);
            return new(StorageLocations.Combine(root, path), file.Size, values) { RowsOf = file.DeletionVector is { } vector ? (rows, async, ct) => LeftAsync(fileSystem, vector, rows, async, ct) : null };
        }
    }

    // The rows a deletion vector leaves of a file's.
    private static async ValueTask<RowRanges?> LeftAsync(IFileSystem fileSystem, DeletionVectorDescriptor vector, long rows, bool async, CancellationToken cancellationToken)
    {
        using DeletionVector deleted = await DeletionVector.ReadAsync(fileSystem, vector, async, cancellationToken).ConfigureAwait(false);
        return RowRanges.Of([.. deleted.Rows.Ranges]).Complement(rows);
    }

    /// <summary>The table's rows of some files alone: in each those of the numbers given, or with <paramref name="others"/> all but those; deleted rows are left out of either.</summary>
    /// <param name="rows">The numbers, by the files' indexes. They are not read any more once this returns.</param>
    /// <param name="others">Whether the other rows are meant.</param>
    public DeltaScan Part(RowsByFile rows, bool others)
    {
        Dictionary<int, RowRanges> named = rows.ToDictionary(static f => f.Key, static f => RowRanges.Of([.. f.Value.Ranges]));
        return new(_fileSystem, Snapshot, Dataset.Telling(f => named.TryGetValue(f, out RowRanges? own) ? (count, async, ct) => RowsAsync(f, own, count, async, ct) : null), Columns, new(null)) { _isPart = true };

        async ValueTask<RowRanges?> RowsAsync(int file, RowRanges own, long count, bool async, CancellationToken cancellationToken)
        {
            if (others) own = own.Complement(count);
            return Snapshot.Files[file].DeletionVector is { } vector && await LeftAsync(_fileSystem, vector, count, async, cancellationToken).ConfigureAwait(false) is { } left ? own.Intersect(left) : own;
        }
    }

    /// <summary>How many rows a file has that are not deleted: from the log where that tells, else by the file.</summary>
    public async ValueTask<long> LiveRowsAsync(int file, bool async, CancellationToken cancellationToken)
    {
        AddAction own = Snapshot.Files[file];
        if (LogStatistics.RecordsOf(own) is { } records) return records - (own.DeletionVector?.Cardinality ?? 0);
        var only = new bool[Snapshot.Files.Count];
        only[file] = true;
        using ParquetDatasetReader reader = Dataset.Only(only).OpenReader(new ParquetReadOptions { Columns = [] });
        return async ? await reader.CountRowsAsync(cancellationToken).ConfigureAwait(false) : reader.CountRows();
    }

    private static Apache.Arrow.Schema Identified(Apache.Arrow.Schema columns, Snapshot snapshot) =>
        snapshot.ColumnMappingMode == ColumnMappingMode.None ? columns : DeltaArrow.WithIds(columns, snapshot.Schema);

    /// <summary>The same table, its columns from files read in other types, which hold all the values of its own.</summary>
    public DeltaScan Retyped(Apache.Arrow.Schema columns) => new(_fileSystem, Snapshot, Dataset.Retyped(Identified(columns, Snapshot)), Columns, Statistics);

    /// <summary>
    /// The files that may hold a row the filter keeps, by what the log says of them (their partition values and statistics); all of them where it compares a column in
    /// another type than the table's, of whose values the log says nothing.
    /// </summary>
    /// <param name="filter">A filter over the dataset's columns; null for none.</param>
    public ParquetDataset Matching(ScalarExpr? filter)
    {
        if (filter is null || !ScalarExprOps.collectColumns(filter).All(c => _own.TryGetValue(c, out IArrowType? own) && ArrowTypes.SameType(own, Dataset.Schema.GetFieldByName(c).DataType))) return Dataset;
        List<AddAction> matching = Snapshot.FilesMatching(filter);
        if (matching.Count == Snapshot.Files.Count) return Dataset;
        var keep = new bool[Snapshot.Files.Count];
        int next = 0;
        for (int f = 0; f < keep.Length && next < matching.Count; f++)
        {
            if (!ReferenceEquals(Snapshot.Files[f], matching[next])) continue;
            keep[f] = true;
            next++;
        }
        return Dataset.Only(keep);
    }
}
