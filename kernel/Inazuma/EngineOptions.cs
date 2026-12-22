namespace Kaminari.Inazuma;

/// <summary>How the engine works through the rows: never what it gives.</summary>
/// <param name="BlockRows">The rows of a block (a multiple of 64). Measured flat from 4K to 16K rows, slower below.</param>
/// <param name="CompactBelow">
/// The share of a block's rows a filter keeps at or below which they are compacted before values are computed from them;
/// above it (or when nothing is computed before the next filter or the result) the block goes on whole, with the rows
/// kept as a selection.
/// </param>
/// <param name="BatchRows">The rows a result batch has at least (the last one aside).</param>
internal sealed record EngineOptions(int BlockRows = 8192, double CompactBelow = 0.75, int BatchRows = 65536)
{
    public static EngineOptions Default { get; } = new();
}
