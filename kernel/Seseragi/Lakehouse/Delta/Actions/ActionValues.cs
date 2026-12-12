using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta.Actions;

/// <summary>What the readers of actions (the log's JSON, a checkpoint's Parquet) share: their refusals and how they narrow numbers.</summary>
internal static class ActionValues
{
    /// <summary>The refusal of an action without a field it must have.</summary>
    public static DeltaException Missing(string field, string action) =>
        new($"A '{action}' action lacks the required field '{field}'.");

    /// <summary>A map of the log's text without its null values (a configuration, format options); the shared empty map when none is left.</summary>
    public static IReadOnlyDictionary<string, string> NonNull(Dictionary<string, string?>? map)
    {
        if (map is null || map.Count == 0) return EmptyMap.Instance;
        Dictionary<string, string> result = new(map.Count, StringComparer.Ordinal);
        foreach (var (key, value) in map)
        {
            if (value is not null) result[key] = value;
        }
        return result;
    }

    /// <summary>A field the protocol holds in 32 bits (and, when <paramref name="nonNegative"/>, without a sign: a size or an offset).</summary>
    /// <exception cref="DeltaException">The value does not fit.</exception>
    public static int Int32(long value, string field, string action, bool nonNegative = false) =>
        value is >= int.MinValue and <= int.MaxValue && !(nonNegative && value < 0)
            ? (int)value
            : throw new DeltaException(
                $"The field '{field}' of a '{action}' action is {value}, which is not {(nonNegative ? "a size or offset from 0 to 2147483647" : "a 32-bit integer")}.");
}
