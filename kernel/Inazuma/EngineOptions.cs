namespace Kaminari.Inazuma;

/// <summary>How the engine works through the rows: never what it gives.</summary>
/// <param name="BlockRows">The rows of a block (a multiple of 64). Measured flat from 4K to 16K rows, slower below.</param>
/// <param name="CompactBelow">
/// The share of a block's rows a filter keeps at or below which they are compacted before values are computed from them;
/// above it the block goes on whole, with the rows kept as a selection, as it does when they go to the result (which
/// takes the rows kept as it copies them).
/// </param>
/// <param name="CompactBeforeFilter">
/// The same share when another filter comes next; null: by what the filters to come cost against copying the columns
/// read later (a comparison of numbers is cheaper than any copy, a search in strings dearer than most).
/// </param>
/// <param name="BatchRows">The rows a result batch has at least (the last one aside).</param>
internal sealed record EngineOptions(int BlockRows = 8192, double CompactBelow = 0.75, double? CompactBeforeFilter = null, int BatchRows = 65536)
{
    public static EngineOptions Default { get; } = new();
}
