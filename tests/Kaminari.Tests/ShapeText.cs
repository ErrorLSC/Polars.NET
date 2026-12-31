using System.Collections;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace Kaminari.Tests;

/// <summary>The results of the shapes as text, to compare: by reflection, for anonymous types have no other way.</summary>
internal static class ShapeText
{
    /// <summary>What a query gives, each element as text; in the order they come, or sorted where the query says none.</summary>
    public static List<string> Of(object? result, bool ordered)
    {
        // (The key of a group that is an element or the value; a sequence inside an element may be one in LINQ to Objects, for all its type says.)
        bool groups = result is not IQueryable { ElementType: var element } || element.IsGenericType && element.GetGenericTypeDefinition() == typeof(IGrouping<,>);
        List<string> rows = result is IEnumerable elements and not string && (result is IQueryable || Key(result) == "")
            ? [.. elements.Cast<object?>().Select(e => (groups && e is not null ? Key(e) : "") + Format(e))]
            : [(result is null ? "" : Key(result)) + Format(result)];
        if (!ordered) rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static string Format(object? value) => value switch
    {
        null => "null",
        string text => $"\"{text}\"",
        double number => number.ToString("R", CultureInfo.InvariantCulture),
        DateTime time => time.ToString("O", CultureInfo.InvariantCulture),
        DateOnly day => day.ToString("O", CultureInfo.InvariantCulture),
        // The value, whatever its scale: a decimal comes back without the zeros at its end (1.50 as 1.5), one worked out with those of its column, equal to
        // what went in. What a division gives has those 18 places too, where System.Decimal keeps 28 digits: compared to 15 places.
        decimal number => Math.Round(number, 15).ToString("0.############################", CultureInfo.InvariantCulture),
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
        bool flag => flag ? "true" : "false",
        ITuple tuple => $"({string.Join(", ", Enumerable.Range(0, tuple.Length).Select(i => Format(tuple[i])))})",
        IEnumerable elements => $"[{string.Join(", ", elements.Cast<object?>().Select(Format))}]",
        _ => $"{{{string.Join(", ", value.GetType().GetProperties(BindingFlags.Public | BindingFlags.Instance).Where(static p => p.GetIndexParameters().Length == 0 && p.Name != "EqualityContract").Select(p => $"{p.Name} = {Format(p.GetValue(value))}"))}}}",
    };

    // The key of a group, before its rows.
    private static string Key(object group) =>
        group.GetType().GetInterfaces().FirstOrDefault(static t => t.IsGenericType && t.GetGenericTypeDefinition() == typeof(IGrouping<,>)) is { } grouping
            ? Format(grouping.GetProperty("Key")!.GetValue(group)) + ": "
            : "";
}
