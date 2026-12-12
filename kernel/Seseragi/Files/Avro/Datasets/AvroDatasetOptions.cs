namespace Kaminari.Seseragi.Files.Avro;

/// <summary>
/// How <see cref="AvroDataset.Open(string, AvroDatasetOptions?)"/> finds and describes a dataset's files (see
/// <see cref="DatasetOptions"/>). Files' columns are read as their writer schemas say (decoded into their Arrow types,
/// see <see cref="AvroSchema.ToArrowSchema"/>), then converted to the dataset's types.
/// </summary>
public sealed record AvroDatasetOptions : DatasetOptions
{
    /// <summary>
    /// How the files' columns are matched to the given <see cref="DatasetOptions.Schema"/>'s: by name (the default) or
    /// by Iceberg field id (the writer schemas' <c>field-id</c>, <c>element-id</c>, <c>key-id</c> and <c>value-id</c>
    /// attributes; the given schema's fields carry theirs as <c>PARQUET:field_id</c>), as Iceberg tables match them:
    /// top-level columns and struct fields level by level, lists' elements and maps' keys and values gone through, a
    /// file's fields whose id the schema lacks left out.
    /// </summary>
    public AvroFieldMatching FieldMatching { get; init; }

    /// <summary>
    /// With <see cref="AvroFieldMatching.ByFieldId"/>, the ids of files written without field ids, by their fields'
    /// names (Iceberg's <c>schema.name-mapping.default</c>); null: such a file is an error.
    /// </summary>
    public NameMapping? NameMapping { get; init; }

    /// <summary>
    /// A cache shared by datasets whose files have the same writer schemas: opening a file skips parsing its schema
    /// when a file of the same schema was opened before. See <see cref="AvroReadCache"/>.
    /// </summary>
    public AvroReadCache? Cache { get; init; }

    internal override void Validate()
    {
        base.Validate();
        if (!Enum.IsDefined(FieldMatching)) throw new ArgumentOutOfRangeException(nameof(FieldMatching), FieldMatching, "Unknown field matching.");
        if (FieldMatching == AvroFieldMatching.ByFieldId && Schema is null)
            throw new ArgumentException("Matching columns by field id needs the dataset's schema given (Schema), its fields with their ids (PARQUET:field_id).", nameof(FieldMatching));
        if (CaseInsensitiveNames && FieldMatching == AvroFieldMatching.ByFieldId)
            throw new ArgumentException("Matching by field id leaves names out (a name mapping's names match as spelled): CaseInsensitiveNames does not go with it.", nameof(CaseInsensitiveNames));
        if (NameMapping is not null && FieldMatching != AvroFieldMatching.ByFieldId)
            throw new ArgumentException("A name mapping gives files field ids: it goes with FieldMatching = ByFieldId.", nameof(NameMapping));
    }
}

/// <summary>
/// A file of an Avro dataset (see <see cref="DatasetFile"/>), with what else is known of it beforehand.
/// </summary>
/// <param name="Path">The path, as the store spells it.</param>
/// <param name="Size">The size in bytes, when known (else the store is asked).</param>
/// <param name="PartitionValues">The file's partition values by column (see <see cref="DatasetFile.PartitionValues"/>).</param>
/// <param name="Rows">The rows to read, by their numbers in the file (a deletion vector's complement); null reads every
/// row. Records outside them are passed over without being decoded; blocks holding none of them are not decompressed.</param>
/// <param name="Defaults">The values of columns and struct fields this file lacks (see <see cref="DatasetFile.Defaults"/>).</param>
public sealed record AvroDatasetFile(string Path, long? Size = null, IReadOnlyDictionary<string, object?>? PartitionValues = null,
    Sazanami.Rows.RowRanges? Rows = null, IReadOnlyList<ColumnDefault>? Defaults = null)
    : DatasetFile(Path, Size, PartitionValues, Defaults);
