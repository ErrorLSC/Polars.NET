namespace Polars.NET.Core.Merging;

/// <summary>
/// The target rows a merge's clauses took, by kind: insert, update (matched or not matched by source), delete (likewise).
/// The public APIs give it as their own <c>MergeCounts</c>.
/// </summary>
internal readonly record struct MergeRowCounts(long Inserted, long Updated, long Deleted)
{
    public static readonly MergeRowCounts None = new(0, 0, 0);
}
