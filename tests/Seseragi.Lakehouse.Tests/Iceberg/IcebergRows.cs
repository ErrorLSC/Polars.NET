#nullable enable
using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Rows compared by value, typed by the Arrow schema read: rows read and the corpus's expected rows (Spark's JSON:
/// null fields left out, binary in base64, NaN and infinities as strings, timestamps in microseconds; the Java-written
/// tables' own encoding: uuid text, fixed in hex, LocalTime text) rendered to one canonical text each (strings as the
/// hex of their UTF-8), compared as sorted lists. Decimals compare exactly (unscaled at the column's scale), floats by their shortest round-trip text
/// (-0.0 and 0.0 alike: Spark's JSON loses the sign), maps by their sorted entries.
/// </summary>
internal static class IcebergRows
{
    /// <summary>Every row of the batches, rendered.</summary>
    public static List<string> Render(IEnumerable<RecordBatch> batches)
    {
        List<string> rows = [];
        foreach (RecordBatch batch in batches)
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var sb = new StringBuilder("{");
                    for (int c = 0; c < batch.ColumnCount; c++)
                    {
                        if (c > 0) sb.Append(',');
                        sb.Append(batch.Schema.FieldsList[c].Name).Append(':').Append(Value(batch.Column(c), r));
                    }
                    rows.Add(sb.Append('}').ToString());
                }
            }
        }
        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    /// <summary>Every expected row of a corpus file, rendered by the schema read.</summary>
    public static List<string> Expected(string file, Apache.Arrow.Schema schema)
    {
        List<string> rows = [];
        foreach (string line in File.ReadLines(file))
        {
            using JsonDocument doc = JsonDocument.Parse(line);
            var sb = new StringBuilder("{");
            for (int c = 0; c < schema.FieldsList.Count; c++)
            {
                Field f = schema.FieldsList[c];
                if (c > 0) sb.Append(',');
                sb.Append(f.Name).Append(':').Append(doc.RootElement.TryGetProperty(f.Name, out JsonElement v) ? Json(v, f.DataType) : "null");
            }
            rows.Add(sb.Append('}').ToString());
        }
        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    // ------------------------------------------------------------------ Arrow values

    private static string Value(IArrowArray array, int i)
    {
        if (array.IsNull(i)) return "null";
        return array switch
        {
            BooleanArray a => a.GetValue(i)!.Value ? "true" : "false",
            Int32Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            Int64Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            FloatArray a => FloatText(a.GetValue(i)!.Value),
            DoubleArray a => DoubleText(a.GetValue(i)!.Value),
            Decimal128Array a => DecimalText(BinaryPrimitives.ReadInt128LittleEndian(a.ValueBuffer.Span.Slice((a.Offset + i) * 16, 16)), ((Decimal128Type)a.Data.DataType).Scale),
            Date32Array a => DateOnly.FromDayNumber(DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber + a.Values[i]).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
            TimestampArray a => "ts:" + Micros(a.Values[i], ((TimestampType)a.Data.DataType).Unit),
            Time64Array a => "t:" + Micros(a.Values[i], ((Time64Type)a.Data.DataType).Unit),
            StringArray a => "s:" + Convert.ToHexStringLower(a.GetBytes(i)),
            StringViewArray a => "s:" + Convert.ToHexStringLower(a.GetBytes(i)),
            LargeStringArray a => "s:" + Convert.ToHexStringLower(a.GetBytes(i)),
            LargeBinaryArray a => "b:" + Convert.ToHexStringLower(a.GetBytes(i)),
            BinaryViewArray a => "b:" + Convert.ToHexStringLower(a.GetBytes(i)),
            FixedSizeBinaryArray a => "b:" + Convert.ToHexStringLower(a.GetBytes(i)),
            BinaryArray a => "b:" + Convert.ToHexStringLower(a.GetBytes(i)),
            StructArray a => "{" + string.Join(",", ((StructType)a.Data.DataType).Fields.Select((f, k) => $"{f.Name}:{Value(a.Fields[k], i)}")) + "}",
            MapArray m => "{" + string.Join(",", Enumerable.Range(m.ValueOffsets[i], m.ValueOffsets[i + 1] - m.ValueOffsets[i])
                .Select(k => (Key: Value(m.Keys, k), Value: Value(m.Values, k))).OrderBy(e => e.Key, StringComparer.Ordinal).Select(e => $"{e.Key}=>{e.Value}")) + "}",
            ListArray l => "[" + string.Join(",", Enumerable.Range(l.ValueOffsets[i], l.ValueOffsets[i + 1] - l.ValueOffsets[i]).Select(k => Value(l.Values, k))) + "]",
            LargeListArray l => "[" + string.Join(",", Enumerable.Range((int)l.ValueOffsets[i], (int)(l.ValueOffsets[i + 1] - l.ValueOffsets[i])).Select(k => Value(l.Values, k))) + "]",
            _ => throw new NotSupportedException($"No rendering for {array.Data.DataType.Name}."),
        };
    }

    private static long Micros(long value, TimeUnit unit) => unit switch
    {
        TimeUnit.Second => value * 1_000_000,
        TimeUnit.Millisecond => value * 1000,
        TimeUnit.Microsecond => value,
        _ => value % 1000 == 0 ? value / 1000 : throw new InvalidOperationException("Nanoseconds the expected rows cannot tell."),
    };

    private static string FloatText(float f) => float.IsNaN(f) ? "NaN" : float.IsInfinity(f) ? (f > 0 ? "Infinity" : "-Infinity") : f == 0 ? "0" : f.ToString("R", CultureInfo.InvariantCulture);

    private static string DoubleText(double d) => double.IsNaN(d) ? "NaN" : double.IsInfinity(d) ? (d > 0 ? "Infinity" : "-Infinity") : d == 0 ? "0" : d.ToString("R", CultureInfo.InvariantCulture);

    private static string DecimalText(BigInteger unscaled, int scale) => $"{unscaled.ToString(CultureInfo.InvariantCulture)}e-{scale}";

    // ------------------------------------------------------------------ expected values

    private static string Json(JsonElement v, IArrowType type)
    {
        if (v.ValueKind == JsonValueKind.Null) return "null";
        return type switch
        {
            BooleanType => v.GetBoolean() ? "true" : "false",
            Int32Type => v.GetInt32().ToString(CultureInfo.InvariantCulture),
            Int64Type => v.GetInt64().ToString(CultureInfo.InvariantCulture),
            FloatType => v.ValueKind == JsonValueKind.String ? v.GetString()! : FloatText(float.Parse(v.GetRawText(), CultureInfo.InvariantCulture)),
            DoubleType => v.ValueKind == JsonValueKind.String ? v.GetString()! : DoubleText(double.Parse(v.GetRawText(), CultureInfo.InvariantCulture)),
            Decimal128Type d => DecimalText(Exact(v.GetRawText(), d.Scale), d.Scale),
            Date32Type => v.GetString()!,
            TimestampType t => "ts:" + (t.Timezone is null ? WallMicros(v.GetString()!) : InstantMicros(v.GetString()!)),
            Time64Type => "t:" + (TimeOnly.Parse(v.GetString()!, CultureInfo.InvariantCulture).Ticks / 10).ToString(CultureInfo.InvariantCulture),
            StringType or StringViewType => "s:" + Convert.ToHexStringLower(Encoding.UTF8.GetBytes(v.GetString()!)),
            FixedSizeBinaryType => "b:" + v.GetString()!.Replace("-", "").ToLowerInvariant(), // the Java tables' uuid text and fixed hex
            BinaryType or BinaryViewType => "b:" + Convert.ToHexStringLower(Convert.FromBase64String(v.GetString()!)),
            StructType s => "{" + string.Join(",", s.Fields.Select(f => $"{f.Name}:{(v.TryGetProperty(f.Name, out JsonElement x) ? Json(x, f.DataType) : "null")}")) + "}",
            MapType m => "{" + string.Join(",", v.EnumerateObject().Select(p => (Key: KeyText(p.Name, m.KeyField.DataType), Value: Json(p.Value, m.ValueField.DataType)))
                .OrderBy(e => e.Key, StringComparer.Ordinal).Select(e => $"{e.Key}=>{e.Value}")) + "}",
            ListType l => "[" + string.Join(",", v.EnumerateArray().Select(e => Json(e, l.ValueDataType))) + "]",
            _ => throw new NotSupportedException($"No rendering for expected {type.Name}."),
        };
    }

    /// <summary>A map key as Spark's JSON writes it (a string), rendered as the key's type would be.</summary>
    private static string KeyText(string key, IArrowType type) => type switch
    {
        StringType or StringViewType => "s:" + Convert.ToHexStringLower(Encoding.UTF8.GetBytes(key)),
        Int32Type or Int64Type => long.Parse(key, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture),
        _ => throw new NotSupportedException($"No rendering for map keys of {type.Name}."),
    };

    /// <summary>A decimal's text (an exponent allowed) as its unscaled value at <paramref name="scale"/> (exact, or the test fails).</summary>
    private static BigInteger Exact(string text, int scale)
    {
        int e = text.IndexOfAny(['e', 'E']);
        int exponent = e < 0 ? 0 : int.Parse(text[(e + 1)..], CultureInfo.InvariantCulture);
        string mantissa = e < 0 ? text : text[..e];
        int dot = mantissa.IndexOf('.');
        int fraction = dot < 0 ? 0 : mantissa.Length - dot - 1;
        BigInteger digits = BigInteger.Parse(mantissa.Replace(".", ""), CultureInfo.InvariantCulture);
        int shift = scale - fraction + exponent; // value = digits * 10^(exponent - fraction); unscaled = value * 10^scale
        return shift >= 0 ? digits * BigInteger.Pow(10, shift)
            : BigInteger.DivRem(digits, BigInteger.Pow(10, -shift), out BigInteger rest) is var q && rest.IsZero ? q
            : throw new InvalidOperationException($"{text} is finer than scale {scale}.");
    }

    private static long InstantMicros(string text) => (DateTimeOffset.Parse(text, CultureInfo.InvariantCulture).UtcTicks - DateTime.UnixEpoch.Ticks) / 10;

    /// <summary>A wall-clock timestamp's text (no zone) as microseconds from 1970-01-01 00:00 of the same wall clock.</summary>
    private static long WallMicros(string text) =>
        (DateTime.ParseExact(text, "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF", CultureInfo.InvariantCulture, DateTimeStyles.None).Ticks - DateTime.UnixEpoch.Ticks) / 10;
}
