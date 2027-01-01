using System.Collections.Frozen;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>Files of a table written again without a change of its rows, whoever reads and writes those: which go together, and what the log says of it.</summary>
internal static class Compaction
{
    /// <summary>The files of a table grouped by partition (all of them in one group for an unpartitioned table).</summary>
    public static IEnumerable<List<AddAction>> ByPartition(Snapshot table, IEnumerable<AddAction> files) =>
        files.GroupBy(f =>
            {
                Dictionary<string, string?> values = table.PartitionValuesOf(f);
                return string.Join("\u0001", table.PartitionColumns.Select(c => values.GetValueOrDefault(c) is string v ? "V" + v : "N"));
            }, StringComparer.Ordinal)
            .Select(List<AddAction> (g) => [.. g]);

    /// <summary>
    /// The partition filters of an OPTIMIZE or REORG … WHERE, by the table's partition column names (any case, as
    /// Spark resolves them); empty when none. Refuses other columns as Spark does.
    /// </summary>
    public static List<(string Column, string? Value)> PartitionFilters(Snapshot snapshot, IReadOnlyDictionary<string, string?>? filters) =>
        [.. (filters ?? FrozenDictionary<string, string?>.Empty).Select(f => (
            snapshot.PartitionColumns.FirstOrDefault(c => string.Equals(c, f.Key, StringComparison.OrdinalIgnoreCase))
                ?? throw new DeltaException(
                    $"Predicate references non-partition column '{f.Key}'. Only the partition columns may be referenced: [{string.Join(", ", snapshot.PartitionColumns)}]"),
            f.Value))];

    /// <summary>Whether the file is in a partition the filters choose (text as in the log; null: the column is null).</summary>
    public static bool InPartitions(Snapshot snapshot, AddAction file, List<(string Column, string? Value)> filters)
    {
        if (filters.Count == 0) return true;
        Dictionary<string, string?> values = snapshot.PartitionValuesOf(file);
        return filters.All(f => values.GetValueOrDefault(f.Column) == f.Value);
    }

    /// <summary>
    /// The WHERE of an OPTIMIZE or REORG as Spark records it in <c>predicate</c>: the unresolved expression's text,
    /// <c>('p = v)</c> or <c>isnull('p)</c>, joined left to right by <c>AND</c>; <c>[]</c> without one.
    /// </summary>
    public static string WherePredicate(IReadOnlyDictionary<string, string?>? filters) => filters is not { Count: > 0 }
        ? "[]"
        : JsonText.StringArray([filters
            .Select(f => f.Value is null ? $"isnull('{f.Key})" : $"('{f.Key} = {f.Value})")
            .Aggregate((left, right) => $"({left} AND {right})")]);

    /// <summary>
    /// Bins of one partition's files to compact into one file each: files below half the target size, or with a deletion vector, packed in size order up to 1.2 times the target.
    /// A bin worth no rewrite (a single file without a deletion vector) is dropped.
    /// </summary>
    /// <remarks>Each is to be written as one file: cut again by size it would leave small files that the next time are compacted once more.</remarks>
    public static IEnumerable<List<AddAction>> Bins(IEnumerable<AddAction> files, long target) =>
        Pack(files.Where(f => f.Size < target / 2 || f.DeletionVector is not null), target)
            .Where(static bin => bin.Count > 1 || bin.Any(static f => f.DeletionVector is not null));

    /// <summary>Files of one partition packed in size order into bins of up to 1.2 times the target size.</summary>
    public static IEnumerable<List<AddAction>> Pack(IEnumerable<AddAction> files, long target)
    {
        long max = target + target / 5;
        List<AddAction> bin = [];
        long size = 0;
        foreach (AddAction file in files.OrderBy(static f => f.Size))
        {
            if (bin.Count > 0 && size + file.Size > max)
            {
                yield return bin;
                bin = [];
                size = 0;
            }
            bin.Add(file);
            size += file.Size;
        }
        if (bin.Count > 0) yield return bin;
    }

    /// <summary>The ranges the values of a column that rows are clustered by are cut into (Spark's <c>mdc.rangeId.max</c>).</summary>
    public const int RangeIds = 1000;

    /// <summary>About how many rows are looked at for where those ranges end.</summary>
    public const int SampleRows = 100_000;

    /// <summary>A column to Z-order by, as the table writes its name, which may be given in any case, as Spark resolves it.</summary>
    /// <exception cref="DeltaException">There is none, or rows are not Z-ordered by it.</exception>
    public static string ZOrderColumn(Snapshot table, string column)
    {
        StructField field = table.Schema.Fields.FirstOrDefault(f => string.Equals(f.Name, column, StringComparison.OrdinalIgnoreCase))
            ?? throw new DeltaException($"The table has no column '{column}' to Z-order by (its columns: {string.Join(", ", table.Schema.Fields.Select(static f => f.Name))}).");
        if (table.PartitionColumns.Contains(field.Name))
            throw new DeltaException($"'{column}' is a partition column: every row of a partition has the same value, so Z-ordering by it does nothing.");
        if (field.Type is not (PrimitiveType or DecimalType) || field.Type is PrimitiveType { Name: PrimitiveType.Binary or PrimitiveType.Variant })
            throw new DeltaException($"The column '{column}' of type {field.Type} cannot be Z-ordered by.");
        return field.Name;
    }

    /// <summary>The rows each file gets, at most, of those that are written in an order: as Spark makes max(1, ⌊bytes / target⌋) files of them.</summary>
    /// <param name="files">The files the rows are in now.</param>
    /// <param name="rows">How many there are.</param>
    /// <param name="target">The size a file is to have.</param>
    public static long RowsPerFile(IEnumerable<AddAction> files, long rows, long target)
    {
        long count = Math.Max(1, files.Sum(static f => f.Size) / target);
        return Math.Max(1, (rows + count - 1) / count);
    }

    /// <summary>The same file, marked as rows rearranged rather than changed (clustered files with their cube).</summary>
    public static AddAction Rearranged(AddAction add, IReadOnlyDictionary<string, string?>? tags = null, string? clusteringProvider = null) => new()
    {
        Path = add.Path,
        PartitionValues = add.PartitionValues,
        Size = add.Size,
        ModificationTime = add.ModificationTime,
        DataChange = false,
        Stats = add.Stats,
        // The file's own tags (the IcebergCompat version) stay beside the clustering ones.
        Tags = tags is null ? add.Tags : add.Tags is null ? tags : new Dictionary<string, string?>([.. add.Tags, .. tags], StringComparer.Ordinal),
        ClusteringProvider = clusteringProvider ?? add.ClusteringProvider,
    };

    /// <summary>The commit of an OPTIMIZE that is not one of a clustered table.</summary>
    /// <param name="files">The table's storage.</param>
    /// <param name="table">The version whose files are written again.</param>
    /// <param name="rewritten">Those files: a concurrent change to one of them is a conflict, new files are not.</param>
    /// <param name="predicate">What is said of the partitions that were chosen, as JSON.</param>
    /// <param name="zOrderBy">The columns the rows were ordered by.</param>
    public static Transaction Begin(IWritableFileSystem files, Snapshot table, IEnumerable<AddAction> rewritten, string predicate, IReadOnlyList<string> zOrderBy) =>
        Transaction.Start(files, table, "OPTIMIZE")
            .ReadFiles(rewritten)
            .WithParameter("predicate", predicate)
            .WithParameter("zOrderBy", JsonText.StringArray(zOrderBy))
            .WithParameter("clusterBy", "[]")
            .WithParameter("auto", false);

    /// <summary>Adds the files that go and come to a commit, with the metrics Spark records.</summary>
    /// <param name="transaction">The commit.</param>
    /// <param name="plan">The files.</param>
    /// <param name="consideredFiles">How many files were looked at.</param>
    public static void AddTo(Transaction transaction, DmlPlan plan, int consideredFiles)
    {
        foreach (RemoveAction remove in plan.Removes) transaction.Add(remove);
        foreach (AddAction add in plan.Adds) transaction.Add(add);
        transaction.WithMetric("numRemovedFiles", plan.Removes.Count)
                   .WithMetric("numAddedFiles", plan.Adds.Count)
                   .WithMetric("numRemovedBytes", plan.Removes.Sum(static r => r.Size ?? 0))
                   .WithMetric("numAddedBytes", plan.Adds.Sum(static a => a.Size))
                   .WithMetric("numDeletionVectorsRemoved", plan.Removes.Count(static r => r.DeletionVector is not null))
                   .WithMetric("totalConsideredFiles", consideredFiles);
        // The size distribution of the files written, as Spark reports it.
        long[] sizes = [.. plan.Adds.Select(static f => f.Size).Order()];
        if (sizes.Length == 0) return;
        transaction.WithMetric("minFileSize", sizes[0]).WithMetric("maxFileSize", sizes[^1])
                   .WithMetric("p25FileSize", Percentile(0.25)).WithMetric("p50FileSize", Percentile(0.5))
                   .WithMetric("p75FileSize", Percentile(0.75));

        long Percentile(double q) => sizes[Math.Min(sizes.Length - 1, (int)(q * sizes.Length))];
    }
}
