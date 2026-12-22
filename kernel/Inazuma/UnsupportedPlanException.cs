namespace Kaminari.Inazuma;

/// <summary>A plan holds parts the engine does not run (yet): all of them, each named.</summary>
internal sealed class UnsupportedPlanException(IReadOnlyList<string> parts)
    : NotSupportedException("The Inazuma engine does not run this plan:\n- " + string.Join("\n- ", parts))
{
    /// <summary>Each part the engine does not run, in plan order from the source up.</summary>
    public IReadOnlyList<string> Parts { get; } = parts;
}
