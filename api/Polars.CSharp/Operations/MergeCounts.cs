namespace Polars.CSharp;

/// <summary>
/// The target rows a merge inserted, updated and deleted: those its insert, update and delete clauses took, as SQL's
/// <c>MERGE</c> counts them. A row an update clause takes counts as updated whether or not its values change; a row no
/// clause takes is not counted.
/// </summary>
/// <param name="Inserted">The rows the insert clauses added (source rows no target row matches).</param>
/// <param name="Updated">The target rows the update clauses changed, matched or not matched by the source.</param>
/// <param name="Deleted">The target rows the delete clauses removed, matched or not matched by the source.</param>
public readonly record struct MergeCounts(long Inserted, long Updated, long Deleted)
{
    /// <summary>The rows inserted, updated and deleted, together.</summary>
    public long Affected => Inserted + Updated + Deleted;

    internal static MergeCounts Of(global::Polars.NET.Core.Merging.MergeRowCounts counts) => new(counts.Inserted, counts.Updated, counts.Deleted);
}
