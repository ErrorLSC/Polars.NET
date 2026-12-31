namespace Kaminari;

/// <summary>What a column holds: a row of what <see cref="DataFrame.Summarize"/> gives.</summary>
/// <param name="Name">The column's name.</param>
/// <param name="Type">Its type, as <see cref="TableSchema"/> writes it.</param>
/// <param name="Count">How many rows have a value.</param>
/// <param name="NullCount">How many have none.</param>
/// <param name="Distinct">How many different values there are, a null not counted.</param>
/// <param name="Min">The least value as text, by SQL's order: of texts that of their bytes, NaN above every number. Null where there is no value, and for lists, records and maps, which have no order.</param>
/// <param name="Max">The greatest value, likewise.</param>
/// <param name="Mean">The mean of a column of numbers; null for any other, for <see cref="Half"/>, and where there is no value.</param>
public sealed record ColumnSummary(string Name, string Type, long Count, long NullCount, long Distinct, string? Min, string? Max, double? Mean);
