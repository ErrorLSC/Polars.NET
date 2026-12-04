using System.Globalization;
using System.Numerics;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// The values fields read as where a data file lacks them (the spec's column projection): a file's identity partition
/// values (<see cref="Identity"/>), then the schema's <c>initial-default</c>s (<see cref="Initial"/>), else nulls.
/// </summary>
internal static class IcebergDefaults
{
    /// <summary>The <c>initial-default</c>s of <paramref name="schema"/>'s fields at any depth, as dataset defaults.</summary>
    /// <exception cref="IcebergException">A default is not a value of its field's type, or one a dataset cannot take (a list's or map's).</exception>
    public static List<ColumnDefault> Initial(IcebergSchema schema) => Of(schema.Struct, write: false);

    /// <summary>
    /// The <c>write-default</c>s of <paramref name="fields"/> and the fields at any depth below them, as defaults of
    /// values (the values writers fill in where rows lack a field).
    /// </summary>
    /// <exception cref="IcebergException">A default is not a value of its field's type, or one a dataset cannot take (a list's or map's).</exception>
    public static List<ColumnDefault> Write(IcebergStruct fields) => Of(fields, write: true);

    private static List<ColumnDefault> Of(IcebergStruct root, bool write)
    {
        List<ColumnDefault> defaults = [];
        Walk(root, []);
        return defaults;

        void Walk(IcebergType type, string[] path)
        {
            switch (type)
            {
                case IcebergStruct s:
                    foreach (IcebergField f in s.Fields)
                    {
                        string[] here = [.. path, f.Name];
                        if ((write ? f.WriteDefault : f.InitialDefault) is { } json && Value(json, f.Type, string.Join('.', here), write) is var (has, value) && has)
                            defaults.Add(new ColumnDefault(here, value));
                        Walk(f.Type, here);
                    }
                    break;
                case IcebergList l:
                    Walk(l.Element, path); // a dataset's paths go through a list's elements
                    break;
                case IcebergMap m:
                    Walk(m.Key, [.. path, "key"]);
                    Walk(m.Value, [.. path, "value"]);
                    break;
            }
        }
    }

    /// <summary>
    /// A data file's identity partition values, as defaults of their source columns (struct fields reached through
    /// structs only): read where the file lacks the column (files migrated from Hive tables).
    /// </summary>
    public static List<ColumnDefault> Identity(ContentFile file, PartitionSpec spec, IcebergSchema schema)
    {
        List<ColumnDefault> defaults = [];
        for (int i = 0; i < spec.Fields.Count && i < file.Partition.Length; i++)
        {
            PartitionField field = spec.Fields[i];
            if (field.Transform.Kind != TransformKind.Identity || file.Partition[i] is not { } value) continue;
            if (PathOf(schema.Struct, field.SourceId) is not var (path, source)) continue; // the source column was dropped
            defaults.Add(new ColumnDefault(path, Partition(value, source)));
        }
        return defaults;
    }

    /// <summary>The names from the top down to field <paramref name="id"/> through structs, and its type; null when not reached so.</summary>
    private static (string[] Path, IcebergType Type)? PathOf(IcebergStruct s, int id)
    {
        foreach (IcebergField f in s.Fields)
        {
            if (f.Id == id) return ([f.Name], f.Type);
            if (f.Type is IcebergStruct nested && PathOf(nested, id) is var (path, type)) return ([f.Name, .. path], type);
        }
        return null;
    }

    /// <summary>A partition value of a source column's type, as a dataset default takes it (exact: see <see cref="ColumnDefault"/>).</summary>
    private static object Partition(object value, IcebergType source) => (value, source) switch
    {
        (int days, IcebergPrimitive { Kind: PrimitiveKind.Date }) => DateOnly.FromDayNumber(DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber + days),
        (long micros, IcebergPrimitive { Kind: PrimitiveKind.Time }) => TimeSpan.FromTicks(micros * 10),
        (long micros, IcebergPrimitive { Kind: PrimitiveKind.Timestamp }) => DateTime.UnixEpoch.AddTicks(micros * 10),
        (long micros, IcebergPrimitive { Kind: PrimitiveKind.TimestampTz }) => new DateTimeOffset(DateTime.UnixEpoch.AddTicks(micros * 10), TimeSpan.Zero),
        (long nanos, IcebergPrimitive { Kind: PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs } p) => NanosText(nanos, p.Kind == PrimitiveKind.TimestampTzNs),
        (IcebergDecimal d, _) => DecimalText(d.Unscaled, d.Scale),
        _ => value,
    };

    private static string NanosText(long nanos, bool zoned)
    {
        long seconds = Math.DivRem(nanos, 1_000_000_000, out long fraction);
        if (fraction < 0)
        {
            seconds--;
            fraction += 1_000_000_000;
        }
        string text = DateTime.UnixEpoch.AddSeconds(seconds).ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture) + "." + fraction.ToString("D9", CultureInfo.InvariantCulture);
        return zoned ? text + "+00:00" : text;
    }

    private static string DecimalText(Int128 unscaled, int scale)
    {
        string digits = BigInteger.Abs((BigInteger)unscaled).ToString(CultureInfo.InvariantCulture);
        string sign = unscaled < 0 ? "-" : "";
        if (scale <= 0) return sign + digits + (scale < 0 ? $"E+{-scale}" : "");
        digits = digits.PadLeft(scale + 1, '0');
        return $"{sign}{digits[..^scale]}.{digits[^scale..]}";
    }

    /// <summary>
    /// A JSON single value (Appendix D) of type <paramref name="type"/> as a dataset default: (false, _) for a JSON null
    /// (no default: nulls). Numbers and texts of dates, times, timestamps and decimals pass as text (the dataset converts
    /// them exactly); binaries and fixed values are hex; uuids their 16 bytes; a struct's default is an object (its
    /// fields take their own defaults).
    /// </summary>
    internal static (bool Has, object? Value) Value(string json, IcebergType type, string field, bool write = false)
    {
        string kind = write ? "write default" : "initial default";
        ReadOnlySpan<byte> s = System.Text.Encoding.UTF8.GetBytes(json);
        JsonSlot slot;
        try
        {
            slot = JsonFields.Root(s);
        }
        catch (JsonSyntaxException e)
        {
            throw Invalid(field, json, e.Message, kind);
        }
        if (slot.Type == JsonTokenType.Null) return (false, null);
        try
        {
            return (true, (type, slot.Type) switch
            {
                (IcebergStruct, JsonTokenType.StartObject) => ColumnDefault.Struct,
                (IcebergList or IcebergMap, _) => throw new IcebergException(
                    $"The field '{field}' has a non-null {kind} ({json}): defaults of lists and maps are not read by this kernel."),
                (IcebergPrimitive { Kind: PrimitiveKind.Boolean }, JsonTokenType.True or JsonTokenType.False) => slot.Type == JsonTokenType.True,
                (IcebergPrimitive { Kind: PrimitiveKind.Int or PrimitiveKind.Long or PrimitiveKind.Float or PrimitiveKind.Double }, JsonTokenType.Number) =>
                    System.Text.Encoding.UTF8.GetString(JsonFields.Text(s, slot)),
                (IcebergPrimitive { Kind: PrimitiveKind.Binary or PrimitiveKind.Fixed }, JsonTokenType.String) => Convert.FromHexString(JsonFields.String(s, slot, field)!),
                (IcebergPrimitive { Kind: PrimitiveKind.Uuid }, JsonTokenType.String) => Convert.FromHexString(JsonFields.String(s, slot, field)!.Replace("-", "")),
                (IcebergPrimitive { Kind: PrimitiveKind.String or PrimitiveKind.Decimal or PrimitiveKind.Date or PrimitiveKind.Time or PrimitiveKind.Timestamp
                    or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs }, JsonTokenType.String) => JsonFields.String(s, slot, field)!,
                _ => throw Invalid(field, json, $"not a value of {type}", kind),
            });
        }
        catch (FormatException e)
        {
            throw Invalid(field, json, e.Message, kind);
        }
    }

    private static IcebergException Invalid(string field, string json, string why, string kind) =>
        new($"The {kind} of '{field}' ({json}) is not valid: {why}.");
}
