using System.Globalization;
using System.Text;

namespace Kaminari.Sazanami.Variants;

/// <summary>One step of a <see cref="VariantPath"/>: an object field by name, or an array element by position.</summary>
/// <param name="Name">The field name; null for an element step.</param>
/// <param name="Index">The element position (from 0); unused for a field step.</param>
public readonly record struct VariantPathStep(string? Name, int Index)
{
    /// <summary>Whether the step takes an array element.</summary>
    public bool IsIndex => Name is null;

    /// <inheritdoc/>
    public override string ToString() => IsIndex ? string.Create(CultureInfo.InvariantCulture, $"[{Index}]") : $"['{Name}']";
}

/// <summary>
/// A path into Variant values in Spark's syntax (<c>variant_get</c>): <c>$</c>, then steps <c>.name</c> (up to the
/// next <c>.</c> or <c>[</c>), <c>['name']</c> or <c>["name"]</c> (any text without the quote), and <c>[n]</c>
/// (a non-negative position).
/// </summary>
public sealed class VariantPath
{
    private VariantPath(string text, VariantPathStep[] steps)
    {
        Text = text;
        Steps = steps;
        Names = [.. steps.Select(static s => s.Name is null ? [] : Encoding.UTF8.GetBytes(s.Name))];
    }

    /// <summary>The UTF-8 bytes of each step's name (empty for element steps).</summary>
    internal byte[][] Names { get; }

    /// <summary>The path as written.</summary>
    public string Text { get; }

    /// <summary>The steps, in order (none for <c>$</c>, the value itself).</summary>
    public IReadOnlyList<VariantPathStep> Steps { get; }

    /// <summary>Parses a path.</summary>
    /// <exception cref="FormatException">The text is not a path (the message says where it stops being one).</exception>
    public static VariantPath Parse(string path)
    {
        ArgumentNullException.ThrowIfNull(path);
        if (!path.StartsWith('$')) throw Bad(path, 0, "a path starts with '$'");
        List<VariantPathStep> steps = [];
        int at = 1;
        while (at < path.Length)
        {
            switch (path[at])
            {
                case '.':
                {
                    int end = path.IndexOfAny(['.', '['], at + 1);
                    if (end < 0) end = path.Length;
                    if (end == at + 1) throw Bad(path, at, "a '.' is followed by a field name");
                    steps.Add(new VariantPathStep(path[(at + 1)..end], 0));
                    at = end;
                    break;
                }
                case '[' when at + 1 < path.Length && path[at + 1] is '\'' or '"':
                {
                    char quote = path[at + 1];
                    int close = path.IndexOf(quote, at + 2);
                    if (close < 0 || close + 1 >= path.Length || path[close + 1] != ']') throw Bad(path, at, $"a [{quote} is closed by {quote}]");
                    steps.Add(new VariantPathStep(path[(at + 2)..close], 0));
                    at = close + 2;
                    break;
                }
                case '[':
                {
                    int close = path.IndexOf(']', at + 1);
                    if (close < 0 || !int.TryParse(path.AsSpan(at + 1, close - at - 1), NumberStyles.None, CultureInfo.InvariantCulture, out int index)) // digits only
                        throw Bad(path, at, "a [ holds a quoted name or a non-negative position");
                    steps.Add(new VariantPathStep(null, index));
                    at = close + 1;
                    break;
                }
                default:
                    throw Bad(path, at, "steps are .name, ['name'] or [position]");
            }
        }
        return new VariantPath(path, [.. steps]);
    }

    /// <inheritdoc/>
    public override string ToString() => Text;

    private static FormatException Bad(string path, int at, string rule) =>
        new(string.Create(CultureInfo.InvariantCulture, $"'{path}' is not a variant path at character {at}: {rule}."));
}

internal static class PathText
{
    public static bool ContainsOnlyDigits(this ReadOnlySpan<char> text) => !text.IsEmpty && !text.ContainsAnyExceptInRange('0', '9');
}
