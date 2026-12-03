namespace Polars.NET.Core.IO;

/// <summary>How the rewrites of a table's files (compaction, Z-ordering, purges) are run.</summary>
internal static class RewriteGroups
{
    /// <summary>
    /// The most groups of files (Iceberg's file groups, Delta's bins) rewritten at once. Each group's read and write
    /// already run on several threads, but a small group leaves most of them idle (its files' footers, its output's last
    /// row group): small groups side by side keep the machine busy. Tests set it (one at a time, to compare).
    /// </summary>
    internal static int AtOnce = 4;

    /// <summary>
    /// The input (bytes of the files read) of the groups rewritten at once, at most: a group's memory grows with its
    /// input (a sorted or Z-ordered group's most), and what it gains by running beside others shrinks with it, so large
    /// groups are rewritten one at a time.
    /// </summary>
    internal const long InFlightBytes = 64L << 20;

    /// <summary>
    /// How many of these groups are rewritten at once: as many as fit <see cref="InFlightBytes"/> when each is as large
    /// as the largest, at least one, at most <see cref="AtOnce"/>.
    /// </summary>
    /// <param name="inputBytes">Each group's input.</param>
    internal static int Window(IEnumerable<long> inputBytes)
    {
        long largest = Math.Max(1, inputBytes.DefaultIfEmpty(0).Max());
        return (int)Math.Clamp(InFlightBytes / largest, 1, Math.Max(1, AtOnce));
    }
}
