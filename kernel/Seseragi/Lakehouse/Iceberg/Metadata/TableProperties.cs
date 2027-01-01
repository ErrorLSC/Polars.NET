using System.Globalization;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>
/// A table's properties that are whole numbers, or true or false, read as Java's <c>PropertyUtil</c> reads them. Numbers
/// (<c>Long.parseLong</c>, <c>Integer.parseInt</c>): digits after an optional sign, nothing around them (ASCII digits
/// only: Java also reads other scripts' decimal digits, which no engine writes); a value that is not one is refused, as
/// Java refuses it, rather than passed over for the default. True or false (<c>Boolean.parseBoolean</c>): never refused.
/// </summary>
internal static class TableProperties
{
    /// <summary>The property <paramref name="key"/> as a long; null when it is not set.</summary>
    /// <param name="properties">The table's properties.</param>
    /// <param name="key">The property.</param>
    /// <param name="fix">What to give instead, when the value is not a whole number (null: a whole number, or no value for the default).</param>
    /// <exception cref="IcebergException">The value is not a whole number of 64 bits.</exception>
    public static long? Long(IReadOnlyDictionary<string, string> properties, string key, string? fix = null) =>
        !properties.TryGetValue(key, out string? value) ? null
        : long.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long n) ? n
        : throw NotANumber(key, value, "", fix);

    /// <summary>The property <paramref name="key"/> as an int; null when it is not set.</summary>
    /// <inheritdoc cref="Long" path="/param"/>
    /// <exception cref="IcebergException">The value is not a whole number of 32 bits.</exception>
    public static int? Int(IReadOnlyDictionary<string, string> properties, string key, string? fix = null) =>
        !properties.TryGetValue(key, out string? value) ? null
        : int.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int n) ? n
        : throw NotANumber(key, value, long.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out _) ? " of 32 bits" : "", fix);

    /// <summary>
    /// Whether the property <paramref name="key"/> is <c>true</c>, in any case; any other value is false, as Java has it
    /// ("no", "1" and " true" too).
    /// </summary>
    /// <param name="properties">The table's properties.</param>
    /// <param name="key">The property.</param>
    /// <param name="otherwise">What it is when it is not set.</param>
    public static bool Bool(IReadOnlyDictionary<string, string> properties, string key, bool otherwise) =>
        properties.TryGetValue(key, out string? value) ? value.Equals("true", StringComparison.OrdinalIgnoreCase) : otherwise;

    private static IcebergException NotANumber(string key, string value, string width, string? fix) =>
        new($"The table's {key} is '{value}', which is not a whole number{width}: {fix ?? "give one (digits, no spaces), or remove the property for its default"}.");
}
