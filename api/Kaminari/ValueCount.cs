namespace Kaminari;

/// <summary>A value and how often it comes: a row of what <see cref="Linq.FrameExtensions.ValueCounts{T}"/> gives.</summary>
/// <param name="Value">The value; null for the rows that have none.</param>
/// <param name="Count">How many rows have it.</param>
public sealed record ValueCount<T>(T Value, long Count);
