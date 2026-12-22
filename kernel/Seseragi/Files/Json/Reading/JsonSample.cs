using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Json.Reading;

/// <summary>
/// A whole unit's records taken in apart from the units before it, to infer the columns from many units side by side:
/// merged with them in input order. A unit with a record that fails has no <see cref="Shape"/>: the reader walks it in
/// order, so that failures are found and named in one place.
/// </summary>
internal sealed class JsonSample : IDisposable
{
    /// <summary>What the unit's records hold, or null when they are to be walked in order.</summary>
    public JsonShape? Shape { get; private init; }

    /// <summary>The unit's lines.</summary>
    public int Lines { get; private init; }

    /// <summary>Whether the input ended before the unit.</summary>
    public bool End { get; private init; }

    /// <param name="unit">The unit's bytes (null: past the end).</param>
    /// <param name="document">Whether they are a document's elements (else lines).</param>
    /// <param name="shape">Takes the records in; the sample's from here on.</param>
    public static JsonSample Of(TextUnitBytes? unit, bool document, JsonShape shape)
    {
        try
        {
            if (unit is not null)
            {
                var (lines, error) = JsonDecode.Observe(shape, unit, document, long.MaxValue);
                if (error is null) return new JsonSample { Shape = shape, Lines = lines };
            }
        }
        catch
        {
            shape.Dispose();
            throw;
        }
        shape.Dispose();
        return new JsonSample { End = unit is null };
    }

    public void Dispose() => Shape?.Dispose();
}
