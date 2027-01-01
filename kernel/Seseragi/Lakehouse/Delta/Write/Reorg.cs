using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Parquet;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// A REORG: the files of a table chosen for what they still hold (found by their footers) rather than for their size,
/// whoever writes their rows again, and its commit. Partitions are chosen as for an OPTIMIZE (<see cref="Compaction"/>).
/// </summary>
internal static class Reorg
{
    /// <summary>
    /// The files a purge rewrites, as Spark's <c>DeltaPurgeOperation</c>: those whose footer holds a column the
    /// table no longer has, then those with a deletion vector that deletes rows (or whose row count is unknown).
    /// </summary>
    /// <param name="fileSystem">The table's storage.</param>
    /// <param name="table">The table.</param>
    public static List<AddAction> PurgeFiles(IFileSystem fileSystem, Snapshot table)
    {
        string[] hidden = RowTracking.MaterializedColumns(table.Metadata) is var (rowId, commitVersion) ? [rowId, commitVersion] : [];
        List<AddAction> extra = FilesWhere(fileSystem, table, footer => FileTypes.HasExtraColumns(table.Schema, hidden, footer));
        IEnumerable<AddAction> deleted = table.Files.Where(f =>
            f.DeletionVector is { } vector && (f.NumRecords is null || vector.Cardinality > 0));
        return [.. extra.Concat(deleted).Distinct()];
    }

    /// <summary>The files holding a column in a type older than the table's.</summary>
    /// <param name="fileSystem">The table's storage.</param>
    /// <param name="table">The table.</param>
    public static List<AddAction> WidenedFiles(IFileSystem fileSystem, Snapshot table) =>
        FilesWhere(fileSystem, table, footer => FileTypes.HasOlderTypes(table.Schema, table.PartitionColumns, footer));

    /// <summary>The files of a table whose footers pass a test.</summary>
    private static List<AddAction> FilesWhere(IFileSystem fileSystem, Snapshot table, Func<ParquetMetadata, bool> test)
    {
        IReadOnlyList<AddAction> files = table.Files;
        (long Size, ParquetMetadata Footer)[] footers = ParquetFooters.Read(fileSystem, [.. files.Select(f => f.DecodedPath)]);
        return [.. files.Where((_, i) => test(footers[i].Footer))];
    }

    /// <summary>The commit of a REORG.</summary>
    /// <param name="files">The table's storage.</param>
    /// <param name="table">The version whose files are written again.</param>
    /// <param name="rewritten">Those files: a concurrent change to one of them is a conflict, new files are not.</param>
    /// <param name="predicate">What is said of the partitions that were chosen, as JSON (<see cref="Compaction.WherePredicate"/>).</param>
    public static Transaction Begin(IWritableFileSystem files, Snapshot table, IEnumerable<AddAction> rewritten, string predicate) =>
        Transaction.Start(files, table, "REORG")
            .ReadFiles(rewritten)
            .WithParameter("predicate", predicate)
            .WithParameter("applyPurge", true);
}
