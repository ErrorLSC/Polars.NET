using System.Globalization;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using static Kaminari.Seseragi.Lakehouse.Delta.FooterStatistics;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>Gathered statistics written as the log's <c>stats</c> JSON, nested as Spark nests them.</summary>
internal static class StatisticsText
{
    private enum Part { Min, Max, Nulls }

    /// <summary>The stats JSON of the gathered statistics: only the text is allocated.</summary>
    public static string Render(long rowCount, StatisticsLeaves leaves, LeafStatistics[] results, ReadOnlySpan<byte> footer)
    {
        using var buffer = new NativeBufferWriter(1024);
        using (var json = new Utf8JsonWriter(buffer, ActionWriter.JsonOptions))
        {
            json.WriteStartObject();
            json.WriteNumber("numRecords"u8, rowCount);
            if (leaves.Count > 0)
            {
                Section(json, "minValues"u8, leaves, results, Part.Min, footer);
                Section(json, "maxValues"u8, leaves, results, Part.Max, footer);
                Section(json, "nullCount"u8, leaves, results, Part.Nulls, footer);
            }
            json.WriteEndObject();
        }
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>
    /// One section of the stats (minimum, maximum or null count of the leaves that have one), nested under the structs
    /// of the leaves: a struct's object only holds what is written for its fields, and is left out when that is
    /// nothing.
    /// </summary>
    private static void Section(Utf8JsonWriter json, ReadOnlySpan<byte> name, StatisticsLeaves leaves, LeafStatistics[] results, Part part, ReadOnlySpan<byte> footer)
    {
        json.WriteStartObject(name);
        if (leaves.Contiguous)
        {
            // The leaves of a struct follow one another: open its object at its first written leaf, close it after
            // its last.
            int open = 0, previous = -1;
            for (int i = 0; i < leaves.Count; i++)
            {
                if (!Has(results[i], part)) continue;
                int[] prefixes = leaves.Prefixes[i];
                int depth = prefixes.Length - 1, common = 0;
                if (previous >= 0)
                {
                    int[] before = leaves.Prefixes[previous];
                    while (common < open && common < depth && before[common] == prefixes[common]) common++;
                }
                for (; open > common; open--) json.WriteEndObject();
                for (; open < depth; open++) json.WriteStartObject(leaves.Names[i][open]);
                json.WritePropertyName(leaves.Names[i][depth]);
                Value(json, leaves.Types[i], results[i], part, footer);
                previous = i;
            }
            for (; open > 0; open--) json.WriteEndObject();
        }
        else
        {
            List<int> written = [];
            for (int i = 0; i < leaves.Count; i++)
            {
                if (Has(results[i], part)) written.Add(i);
            }
            Nest(json, leaves, results, part, written, 0, footer);
        }
        json.WriteEndObject();

        // Leaves in any order: the values under one struct grouped under its first leaf's place.
        static void Nest(Utf8JsonWriter json, StatisticsLeaves leaves, LeafStatistics[] results, Part part, List<int> items, int depth, ReadOnlySpan<byte> footer)
        {
            foreach (IGrouping<int, int> group in items.GroupBy(i => leaves.Prefixes[i][depth]))
            {
                int first = group.First();
                json.WritePropertyName(leaves.Names[first][depth]);
                List<int> members = [.. group];
                if (members.Count == 1 && leaves.Prefixes[first].Length == depth + 1)
                {
                    Value(json, leaves.Types[first], results[first], part, footer);
                    continue;
                }
                json.WriteStartObject();
                Nest(json, leaves, results, part, members, depth + 1, footer);
                json.WriteEndObject();
            }
        }

        static bool Has(in LeafStatistics result, Part part) => part switch
        {
            Part.Min => result.HasMin,
            Part.Max => result.HasMax,
            _ => result.HasNullCount,
        };

        static void Value(Utf8JsonWriter json, DeltaType type, in LeafStatistics result, Part part, ReadOnlySpan<byte> footer)
        {
            switch (part)
            {
                case Part.Min: Write(json, result.Min, type, footer); break;
                case Part.Max: Write(json, result.Max, type, footer); break;
                default: json.WriteNumberValue(result.NullCount); break;
            }
        }

        // Writes a bound as the log holds it.
        [System.Runtime.CompilerServices.SkipLocalsInit] // per bound: the text is written before it is read
        static void Write(Utf8JsonWriter json, in Bound bound, DeltaType type, ReadOnlySpan<byte> footer)
        {
            Span<byte> text = stackalloc byte[64];
            int length;
            switch (type)
            {
                case DecimalType d:
                    if (bound.Kind == BoundKind.LongDecimal)
                    {
                        json.WriteRawValue(DecimalText.Format(bound.Big(footer), d.Scale, strip: false)); // (beyond 38 digits: kept as written)
                        return;
                    }
                    length = DecimalText.Format(bound.Integer, d.Scale, strip: false, text);
                    break;
                case PrimitiveType { Name: PrimitiveType.Float }:
                    ((float)bound.Float).TryFormat(text, out length, "R", CultureInfo.InvariantCulture);
                    break;
                case PrimitiveType { Name: PrimitiveType.Double }:
                    bound.Float.TryFormat(text, out length, "R", CultureInfo.InvariantCulture);
                    break;
                case PrimitiveType { Name: PrimitiveType.Date }:
                    text[0] = (byte)'"';
                    bound.Day!.Value.TryFormat(text[1..], out length, "yyyy-MM-dd", CultureInfo.InvariantCulture);
                    text[++length] = (byte)'"';
                    length++;
                    break;
                case PrimitiveType { Name: PrimitiveType.Timestamp or PrimitiveType.TimestampNtz } p:
                {
                    text[0] = (byte)'"';
                    bound.Instant!.Value.TryFormat(text[1..], out length, p.Name == PrimitiveType.Timestamp ? "yyyy-MM-dd'T'HH:mm:ss.fff'Z'" : "yyyy-MM-dd'T'HH:mm:ss.fff", CultureInfo.InvariantCulture);
                    text[++length] = (byte)'"';
                    length++;
                    break;
                }
                case PrimitiveType { Name: PrimitiveType.String }:
                    ReadOnlySpan<byte> utf8 = bound.Bytes.In(footer);
                    json.WriteStringValue(utf8[..Utf8Text.Utf16UnitEnd(utf8, FileStatistics.StringPrefixLength)]);
                    return;
                default:
                    json.WriteNumberValue(checked((long)bound.Integer));
                    return;
            }
            json.WriteRawValue(text[..length]); // validated: a float column with a double bound beyond its range gives Infinity, refused as before
        }
    }
}
