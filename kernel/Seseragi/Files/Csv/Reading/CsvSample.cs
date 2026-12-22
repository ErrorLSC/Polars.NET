using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Csv.Reading;

/// <summary>
/// A whole unit's records taken in apart from the units before it, to infer a file's columns from many units side by
/// side: united with them in file order (<see cref="CsvInference.Absorb(CsvInference)"/>). A unit in which any record
/// needs more than that — it fails, or holds more fields than the columns known — has no <see cref="Inference"/>: the
/// reader walks it in order, so failures and wider records are found and named in one place.
/// </summary>
internal sealed class CsvSample : IDisposable
{
    /// <summary>What the unit's records hold, or null when they are to be walked in order.</summary>
    public CsvInference? Inference { get; private init; }

    public long Rows { get; private init; }

    /// <summary>The unit's line ends.</summary>
    public long Lines { get; private init; }

    /// <summary>Whether the input ended before the unit.</summary>
    public bool End { get; private init; }

    /// <param name="unit">The unit's bytes (null: past the end).</param>
    /// <param name="columns">The columns known: no record holds more fields, unless <paramref name="extra"/>.</param>
    /// <param name="extra">Whether further fields are dropped.</param>
    /// <param name="values">How fields become values.</param>
    /// <param name="parseDates">Whether temporal values are taken as such.</param>
    public static CsvSample Of(TextUnitBytes? unit, int columns, bool extra, CsvValueRules values, bool parseDates)
    {
        if (unit is null) return new CsvSample { End = true };
        ReadOnlySpan<byte> bytes = unit.Memory.Span;
        CsvTokenizer tokenizer = values.Tokenizer;
        if (values.Charset.FirstInvalid(bytes) >= 0) return new CsvSample();
        bool clean = values.Charset.Clean(bytes);
        List<CsvField> fields = [];
        var inference = new CsvInference(columns, values, parseDates);
        try
        {
            int pos = 0;
            while ((pos = tokenizer.SkipComments(bytes, pos)) < bytes.Length)
            {
                if (tokenizer.Record(bytes, ref pos, fields, out _, out _) > FieldEnd.Input || (fields.Count > columns && !extra))
                {
                    inference.Dispose();
                    return new CsvSample();
                }
                inference.Observe(bytes, fields, clean);
            }
            return new CsvSample { Inference = inference, Rows = inference.Records, Lines = tokenizer.CountLines(bytes) };
        }
        catch
        {
            inference.Dispose();
            throw;
        }
    }

    public void Dispose() => Inference?.Dispose();
}
