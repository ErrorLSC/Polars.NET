using System.Collections.Frozen;
using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A partition field a new table is to have: its source column (dotted for a struct's field), transform and name.</summary>
/// <param name="Column">The source column.</param>
/// <param name="Transform">The transform, as the spec writes it (<c>identity</c>, <c>bucket[16]</c>, <c>day</c>, ...).</param>
/// <param name="Name">The partition field's name.</param>
internal sealed record NewPartitionField(string Column, string Transform, string Name);

/// <summary>
/// The schema, partition spec and properties of a new table: field ids assigned as Iceberg's Java library assigns them
/// to a new table, partition fields checked against their sources as it checks them.
/// </summary>
internal static class NewTables
{
    /// <summary>The properties Iceberg keeps for itself (they describe the metadata, not settings of the table).</summary>
    private static readonly string[] Reserved =
    [
        "uuid", "snapshot-count", "current-snapshot-id", "current-snapshot-summary", "current-snapshot-timestamp-ms", "current-schema",
        "default-partition-spec", "default-sort-order",
    ];

    /// <summary>
    /// The schema of id 0 with fresh field ids in <paramref name="draft"/>'s shape (its ids are ignored), and the highest
    /// id given (<see cref="FieldIds"/>).
    /// </summary>
    public static (IcebergSchema Schema, int LastColumnId) AssignIds(IcebergStruct draft)
    {
        int last = 0;
        // Geospatial types with Iceberg's defaults written out (geometry(OGC:CRS84), as Java writes a new table's).
        IcebergStruct numbered = FieldIds.Assign((IcebergStruct)IcebergGeo.WithDefaults(draft), ref last, optional: false);
        return (new IcebergSchema(0, numbered, []), last);
    }

    /// <summary>The partition spec of id 0 of <paramref name="fields"/> over <paramref name="schema"/>, field ids from 1000.</summary>
    /// <exception cref="IcebergException">A transform is not one of the spec's, or the field is refused by <see cref="PartitionFields.Check"/>.</exception>
    public static PartitionSpec Spec(IcebergSchema schema, IReadOnlyList<NewPartitionField> fields)
    {
        List<PartitionField> result = new(fields.Count);
        foreach (NewPartitionField field in fields)
        {
            Transform transform = MetadataParser.ParseTransform(field.Transform);
            if (transform.Kind == TransformKind.Unknown)
                throw new IcebergException($"'{field.Transform}' is not a partition transform: use identity, bucket[N], truncate[W], year, month, day, hour or void.");
            IcebergField source = PartitionFields.Check(schema, result, result, field.Column, transform, field.Name, "");
            result.Add(new PartitionField([source.Id], PartitionSpec.FirstFieldId + result.Count, field.Name, transform));
        }
        return new PartitionSpec(0, result);
    }

    /// <summary>The field at a dotted path through structs (a name with a dot is tried whole first, as Java does).</summary>
    internal static IcebergField? Find(IcebergSchema schema, string path)
    {
        return Under(schema.Fields, path);

        static IcebergField? Under(IReadOnlyList<IcebergField> fields, string path)
        {
            if (fields.FirstOrDefault(f => f.Name == path) is { } whole) return whole;
            for (int dot = path.IndexOf('.'); dot > 0; dot = path.IndexOf('.', dot + 1))
            {
                if (fields.FirstOrDefault(f => f.Name == path[..dot]) is { Type: IcebergStruct s } && Under(s.Fields, path[(dot + 1)..]) is { } inner)
                    return inner;
            }
            return null;
        }
    }

    /// <summary>Whether a transform applies to a source type (the spec's table of transforms).</summary>
    internal static bool Applies(TransformKind transform, PrimitiveKind type) => transform switch
    {
        TransformKind.Identity => type is not (PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography or PrimitiveKind.Unknown),
        TransformKind.Void => true,
        TransformKind.Bucket => type is PrimitiveKind.Int or PrimitiveKind.Long or PrimitiveKind.Decimal or PrimitiveKind.Date or PrimitiveKind.Time
            or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs
            or PrimitiveKind.String or PrimitiveKind.Uuid or PrimitiveKind.Fixed or PrimitiveKind.Binary,
        TransformKind.Truncate => type is PrimitiveKind.Int or PrimitiveKind.Long or PrimitiveKind.Decimal or PrimitiveKind.String or PrimitiveKind.Binary,
        TransformKind.Year or TransformKind.Month or TransformKind.Day => type is PrimitiveKind.Date or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz
            or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs,
        TransformKind.Hour => type is PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs,
        _ => false,
    };

    /// <summary>The partition fields of a new table as three lists give them: each one's source column, transform and name.</summary>
    /// <exception cref="ArgumentException">The lists differ in length.</exception>
    public static NewPartitionField[] Partitioning(string[]? columns, string[]? transforms, string[]? names)
    {
        int count = columns?.Length ?? 0;
        if ((transforms?.Length ?? 0) != count || (names?.Length ?? 0) != count)
            throw new ArgumentException("Every partition field needs its column, transform and name.");
        return [.. Enumerable.Range(0, count).Select(i => new NewPartitionField(columns![i], transforms![i], names![i]))];
    }

    /// <summary>
    /// The format version a new table is made in: its <c>format-version</c> property, 2 (the default, as Spark's) or 3
    /// (row lineage, deletion vectors).
    /// </summary>
    /// <exception cref="IcebergException">The property names another version.</exception>
    public static int FormatVersion(IReadOnlyDictionary<string, string>? given) =>
        given is not null && given.TryGetValue("format-version", out string? value)
            ? value.Trim() switch
            {
                "2" => 2,
                "3" => 3,
                _ => throw new IcebergException($"Tables are created in format version 2 or 3 (format-version '{value}' was asked for): this writer writes those."),
            }
            : MetadataJson.FormatVersion;

    /// <summary>
    /// A new table's properties: the given ones, Parquet compressed with ZSTD unless they say otherwise (as Iceberg's
    /// Java library sets it for new tables); <c>format-version</c> checked (<see cref="FormatVersion"/>) and taken out
    /// (it is the metadata's own field), unless <paramref name="keepFormatVersion"/> (a catalog takes it from the
    /// properties, as Java's client sends it).
    /// </summary>
    public static Dictionary<string, string> Properties(IReadOnlyDictionary<string, string>? given, bool keepFormatVersion = false)
    {
        int formatVersion = FormatVersion(given);
        Dictionary<string, string> properties = new(StringComparer.Ordinal);
        if (keepFormatVersion && formatVersion != MetadataJson.FormatVersion) properties["format-version"] = formatVersion.ToString(CultureInfo.InvariantCulture);
        foreach (var (key, value) in given ?? FrozenDictionary<string, string>.Empty)
        {
            if (key == "format-version") continue;
            if (Reserved.Contains(key)) throw new IcebergException($"The table property '{key}' is reserved: Iceberg sets it from the table's metadata.");
            properties[key] = value;
        }
        properties.TryAdd("write.parquet.compression-codec", "zstd");
        // A table this writer could not write into is not made: its data and delete file formats and their settings checked now.
        switch (WriteSettings.DataFormat(properties, "A new table"))
        {
            case TableFileFormat.Avro:
                WriteSettings.AvroCompression(properties);
                break;
            case TableFileFormat.Orc:
                WriteSettings.OrcOptions(properties);
                break;
            default:
                WriteSettings.ParquetCompression(properties);
                break;
        }
        WriteSettings.DeleteFormat(properties, "A new table");
        return properties;
    }

    /// <summary>Refuses a definition given for a table that is there and differs from its own.</summary>
    public static void CheckDefinition(TableMetadata m, NewPartitionField[] partitioning, IReadOnlyDictionary<string, string>? properties, string location)
    {
        if (properties is { Count: > 0 })
            throw new IcebergException($"Table properties are set when a table is created; the table at {location} is there already.");
        if (partitioning.Length == 0) return;
        PartitionSpec asked = Spec(m.CurrentSchema, partitioning);
        PartitionSpec own = m.Spec(m.DefaultSpecId);
        bool same = asked.Fields.Count == own.Fields.Count && asked.Fields.Zip(own.Fields).All(static p =>
            p.First.SourceIds.SequenceEqual(p.Second.SourceIds) && p.First.Transform.Same(p.Second.Transform) && p.First.Name == p.Second.Name);
        if (!same)
            throw new IcebergException($"The table at {location} is partitioned by [{string.Join(", ", own.Fields.Select(f => f.Transform.Text + " " + f.Name))}], "
                                       + "not as the write asks; leave the partitioning out to write into the table as it is.");
    }
}
