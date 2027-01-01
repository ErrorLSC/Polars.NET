using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// Whether the columns of rows go into a table's without a value changed, and the conversion, batch by batch, of those
/// that come in another shape: struct fields by name, fixed and uuid values, variants given as JSON.
/// </summary>
internal static class ColumnFit
{
    /// <summary>
    /// Refuses rows with a column the table lacks, or with values for one of the unknown type (always null, in no data
    /// file); whether a column the table has takes the rows' is <see cref="CheckFits"/>'s to say.
    /// </summary>
    /// <param name="given">The types of the rows' columns, by name.</param>
    /// <param name="schema">The table's columns.</param>
    /// <param name="location">The table, as messages name it.</param>
    public static void CheckNames(IReadOnlyDictionary<string, IcebergType> given, IcebergSchema schema, string location)
    {
        foreach (string extra in given.Keys.Where(k => schema.Fields.All(f => f.Name != k)))
            throw new IcebergException($"The rows have a column '{extra}' the table at {location} lacks (its columns: {string.Join(", ", schema.Fields.Select(f => f.Name))}).");
        foreach (IcebergField unknown in schema.Fields.Where(static f => f.Type is IcebergPrimitive { Kind: PrimitiveKind.Unknown }))
        {
            if (given.TryGetValue(unknown.Name, out IcebergType? data) && data is not IcebergPrimitive { Kind: PrimitiveKind.Unknown })
                throw new IcebergException($"The table's column '{unknown.Name}' is of the unknown type, whose values are all null (no data file holds "
                                           + $"them); the rows give it {data} values: leave the column out of the rows.");
        }
    }

    /// <summary>
    /// Refuses data of a type the table's column cannot take without changing values (or meaning). Struct fields match
    /// by name (case-sensitive, any order): a field the table lacks is refused, one the table requires must be there, an
    /// optional one missing is written null. A fixed column takes binaries (of its length, checked as written), a uuid
    /// column binaries (16 bytes) or text (8-4-4-4-12 hexadecimal digits).
    /// </summary>
    public static void CheckFits(IcebergType data, IcebergType table, string column)
    {
        switch (data, table)
        {
            case (IcebergPrimitive { Kind: PrimitiveKind.Binary }, IcebergPrimitive { Kind: PrimitiveKind.Fixed or PrimitiveKind.Uuid }):
            case (IcebergPrimitive { Kind: PrimitiveKind.String }, IcebergPrimitive { Kind: PrimitiveKind.Uuid }):
            // Well-known binaries go into a geometry or geography column (as its CRS and edges); nulls (the engine's null type) into any.
            case (IcebergPrimitive { Kind: PrimitiveKind.Binary }, IcebergPrimitive { Kind: PrimitiveKind.Geometry or PrimitiveKind.Geography }):
            case (IcebergPrimitive { Kind: PrimitiveKind.Unknown }, _):
            // A variant's storage (its metadata and value binaries, as row-level changes carry variants) into a variant column.
            case (IcebergStruct { Fields: [{ Name: "metadata", Type: IcebergPrimitive { Kind: PrimitiveKind.Binary } }, { Name: "value", Type: IcebergPrimitive { Kind: PrimitiveKind.Binary } }] },
                IcebergPrimitive { Kind: PrimitiveKind.Variant }):
            // JSON texts go into a variant column (as Spark's parse_json encodes them), at the top level.
            case (IcebergPrimitive { Kind: PrimitiveKind.String }, IcebergPrimitive { Kind: PrimitiveKind.Variant }) when !column.Contains('.') && !column.Contains('['):
                return;
            case (IcebergPrimitive { Kind: PrimitiveKind.Geometry or PrimitiveKind.Geography } d, IcebergPrimitive { Kind: PrimitiveKind.Geometry or PrimitiveKind.Geography } t):
                if (!IcebergGeo.Fits(d, t))
                    throw new IcebergException($"The column '{column}' holds {(d.Crs is null ? d.Kind.ToString().ToLowerInvariant() + (d.Kind == PrimitiveKind.Geography ? $" ({d.Algorithm} edges)" : "") : d.ToString())} "
                                               + $"values; the table's column is {t}: give its CRS and edges (geoarrow.wkb metadata), or the well-known binaries alone.");
                return;
            case (IcebergPrimitive d, IcebergPrimitive t):
                // The type itself, a widening Iceberg allows (as a column's type is widened), or microseconds into a nanosecond
                // column (a value out of its range, before 1677 or after 2262, fails as cast).
                bool fits = d.Kind == t.Kind && (d.Kind != PrimitiveKind.Decimal || (d.Scale == t.Scale && d.Precision == t.Precision))
                            || WriteEvolution.Widens(d, t)
                            || (d.Kind, t.Kind) is (PrimitiveKind.Timestamp, PrimitiveKind.TimestampNs) or (PrimitiveKind.TimestampTz, PrimitiveKind.TimestampTzNs);
                if (!fits)
                    throw new IcebergException(t.Kind is PrimitiveKind.Fixed or PrimitiveKind.Uuid
                        ? $"The column '{column}' holds {d} values; the table's column is {t}, which takes {(t.Kind == PrimitiveKind.Uuid ? "binaries of 16 bytes or text (8-4-4-4-12 hexadecimal digits)" : $"binaries of {t.Length} bytes")}."
                        : $"The column '{column}' holds {d} values; the table's column is {t}, which cannot take them without changing them: cast the column first.");
                return;
            case (IcebergStruct d, IcebergStruct t):
                foreach (IcebergField extra in d.Fields.Where(df => t.Fields.All(tf => tf.Name != df.Name)))
                    throw new IcebergException($"The struct column '{column}' has a field '{extra.Name}' the table's lacks (its fields: {string.Join(", ", t.Fields.Select(f => f.Name))}).");
                foreach (IcebergField tf in t.Fields)
                {
                    if (d.Fields.FirstOrDefault(df => df.Name == tf.Name) is { } df) CheckFits(df.Type, tf.Type, $"{column}.{tf.Name}");
                    else if (tf.Required && tf.WriteDefault is null or "null")
                        throw new IcebergException($"The struct column '{column}' lacks the field '{tf.Name}', which the table requires and has no write default "
                                                   + $"to fill in (its fields: {string.Join(", ", t.Fields.Select(f => f.Name))}).");
                }
                return;
            case (IcebergList d, IcebergList t):
                CheckFits(d.Element, t.Element, column + "[]");
                return;
            case (IcebergMap d, IcebergMap t):
                CheckFits(d.Key, t.Key, column + ".key");
                CheckFits(d.Value, t.Value, column + ".value");
                return;
            default:
                throw new IcebergException($"The column '{column}' holds {data} values; the table's column is {table}.");
        }
    }

    /// <summary>
    /// Whether a column of <paramref name="data"/> is shaped into <paramref name="table"/> as it is written rather than
    /// by the engine: struct fields in another order or missing (at any depth), fixed and uuid values.
    /// </summary>
    public static bool NeedsReshape(IcebergType table, IcebergType data) => (table, data) switch
    {
        (IcebergPrimitive { Kind: PrimitiveKind.Fixed or PrimitiveKind.Uuid or PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography }, _) => true,
        (IcebergStruct t, IcebergStruct d) => !t.Fields.Select(f => f.Name).SequenceEqual(d.Fields.Select(f => f.Name), StringComparer.Ordinal)
                                              || t.Fields.Zip(d.Fields).Any(p => NeedsReshape(p.First.Type, p.Second.Type)),
        (IcebergList t, IcebergList d) => NeedsReshape(t.Element, d.Element),
        (IcebergMap t, IcebergMap d) => NeedsReshape(t.Key, d.Key) || NeedsReshape(t.Value, d.Value),
        _ => false,
    };

    /// <summary>Whether a type holds variants or geospatial values at any depth (written as given, tagged as the table's type).</summary>
    public static bool HoldsTagged(IcebergType type) => type switch
    {
        IcebergPrimitive p => p.Kind is PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography,
        IcebergStruct s => s.Fields.Any(f => HoldsTagged(f.Type)),
        IcebergList l => HoldsTagged(l.Element),
        IcebergMap m => HoldsTagged(m.Key) || HoldsTagged(m.Value),
        _ => false,
    };

    /// <summary>Whether a type holds fixed or uuid values at any depth.</summary>
    public static bool HoldsFixedBytes(IcebergType type) => type switch
    {
        IcebergPrimitive p => p.Kind is PrimitiveKind.Fixed or PrimitiveKind.Uuid,
        IcebergStruct s => s.Fields.Any(f => HoldsFixedBytes(f.Type)),
        IcebergList l => HoldsFixedBytes(l.Element),
        IcebergMap m => HoldsFixedBytes(m.Key) || HoldsFixedBytes(m.Value),
        _ => false,
    };

    /// <summary>Whether a column holds variants or geospatial values: binaries that the writer tags as the table's type.</summary>
    public static bool IsTagged(IcebergType type) => type is IcebergPrimitive { Kind: PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography };

    /// <summary>
    /// The conversion of the chunks written into the table's columns (those <paramref name="reshaped"/> marks, see <see cref="NeedsReshape"/>): struct fields
    /// matched by name into the table's order (missing ones null), fixed values into fixed-size binaries of their
    /// length, uuids into 16 bytes (given as bytes or text); compiled with the first chunk's types. Null when no column needs it.
    /// </summary>
    /// <exception cref="IcebergException">A chunk's column cannot be converted (a value that does not fit, as it is written).</exception>
    /// <param name="schema">The columns written (<see cref="WriterSchema.Columns"/>), in the chunks' order.</param>
    /// <param name="reshaped">Which of them are converted.</param>
    /// <param name="location">The table, as messages name it.</param>
    public static Func<RecordBatch, ReshapedBatch>? Reshaper(IcebergSchema schema, bool[] reshaped, string location)
    {
        if (!reshaped.Contains(true)) return null;
        var compiled = new (IArrowType From, ArrowConversion Conversion)?[schema.Fields.Count];
        return chunk =>
        {
            IArrowArray[] arrays = [.. chunk.Arrays];
            List<Field> fields = [.. chunk.Schema.FieldsList];
            List<IArrowArray> converted = [];
            try
            {
                for (int i = 0; i < reshaped.Length; i++)
                {
                    if (!reshaped[i]) continue;
                    IcebergField field = schema.Fields[i];
                    IArrowType from = fields[i].DataType;
                    if (field.Type is IcebergPrimitive { Kind: PrimitiveKind.Variant } && from is StringType or LargeStringType or StringViewType)
                    {
                        // JSON texts into a variant column: encoded as Spark's parse_json encodes them.
                        StructArray variants;
                        using (var parser = new VariantJsonParser())
                        {
                            try
                            {
                                variants = parser.ParseColumn(arrays[i]);
                            }
                            catch (FormatException e)
                            {
                                throw new IcebergException($"The column '{field.Name}' holds text written to the variant column of the table at {location}, "
                                                           + $"which is not a variant: {e.Message}", e);
                            }
                        }
                        converted.Add(variants);
                        arrays[i] = variants;
                        fields[i] = new Field(fields[i].Name, variants.Data.DataType, fields[i].IsNullable, fields[i].HasMetadata ? fields[i].Metadata : null);
                        continue;
                    }
                    if (compiled[i] is not { } c || !ReferenceEquals(c.From, from) && !ArrowTypes.SameType(c.From, from))
                        compiled[i] = c = (from, Compile(field, from, location));
                    IArrowArray array = c.Conversion.Convert(arrays[i]);
                    if (!ReferenceEquals(array, arrays[i])) converted.Add(array);
                    arrays[i] = array;
                    fields[i] = new Field(fields[i].Name, c.Conversion.Target, fields[i].IsNullable, fields[i].HasMetadata ? fields[i].Metadata : null);
                }
            }
            catch (ArrowValueException e)
            {
                foreach (IArrowArray array in converted) array.Dispose();
                throw new IcebergException($"The column '{e.Path}' {e.Message}: the table at {location} cannot take it.", e);
            }
            catch
            {
                foreach (IArrowArray array in converted) array.Dispose();
                throw;
            }
            return new ReshapedBatch(chunk, new RecordBatch(new Schema(fields, chunk.Schema.Metadata), arrays, chunk.Length), [.. converted]);
        };

        static ArrowConversion Compile(IcebergField field, IArrowType from, string location)
        {
            HashSet<string> uuids = new(StringComparer.Ordinal);
            Uuids(field.Type, field.Name, uuids);
            var rules = new ArrowConversionRules(InsertMissingFields: true, FixedBytes: true, UuidPaths: uuids);
            IArrowType target = Target(field.Type, from);
            // Struct fields the rows lack take their write defaults (nulls where none).
            if (ArrowWidening.TryCompile(from, target, rules, field.Name, out var conversion, out var error,
                    WriteDefaults(field, target, location)?.Field(field.Name)))
                return conversion;
            throw new IcebergException($"The column '{error.Path}' cannot be written to the table at {location}: {error.Message} (cast it to the table's type first).");
        }

        // The paths of the uuid values below a column, as the conversions name them.
        static void Uuids(IcebergType type, string path, HashSet<string> into)
        {
            switch (type)
            {
                case IcebergPrimitive { Kind: PrimitiveKind.Uuid }: into.Add(path); break;
                case IcebergStruct s: foreach (IcebergField f in s.Fields) Uuids(f.Type, $"{path}.{f.Name}", into); break;
                case IcebergList l: Uuids(l.Element, path + "[]", into); break;
                case IcebergMap m: Uuids(m.Key, path + "{key}", into); Uuids(m.Value, path + "{value}", into); break;
            }
        }
    }

    /// <summary>
    /// The Arrow type a column of <paramref name="table"/>'s type is written as from data of <paramref name="from"/>: the
    /// table's struct fields in its order, fixed and uuid values as fixed-size binaries, numbers, decimals, dates and
    /// timestamps as the table holds them, text, binaries and times in the data's layout.
    /// </summary>
    public static IArrowType Target(IcebergType table, IArrowType? from)
    {
        if (from is DictionaryType dictionary) from = dictionary.ValueType;
        switch (table)
        {
            case IcebergStruct s:
            {
                var given = from as StructType;
                return new StructType([.. s.Fields.Select(f =>
                {
                    int at = given?.GetFieldIndex(f.Name, StringComparer.Ordinal) ?? -1;
                    return new Field(f.Name, Target(f.Type, at >= 0 ? given!.Fields[at].DataType : null), nullable: true);
                })]);
            }
            case IcebergList l:
            {
                IArrowType element = Target(l.Element, from is ListType or LargeListType or ListViewType or LargeListViewType
                    ? ArrowWidening.ListElement(from) : null);
                return from is ListType or LargeListType or ListViewType or LargeListViewType
                    ? ArrowWidening.WithElement(from, from, element)
                    : new ListType(new Field("element", element, nullable: true));
            }
            case IcebergMap m:
            {
                var given = from as MapType;
                return new MapType(new Field(given?.KeyField.Name ?? "key", Target(m.Key, given?.KeyField.DataType), nullable: false),
                    new Field(given?.ValueField.Name ?? "value", Target(m.Value, given?.ValueField.DataType), nullable: true), given?.KeySorted ?? false);
            }
            case IcebergPrimitive p:
                return p.Kind switch
                {
                    PrimitiveKind.Boolean => BooleanType.Default,
                    PrimitiveKind.Int => Int32Type.Default,
                    PrimitiveKind.Long => Int64Type.Default,
                    PrimitiveKind.Float => FloatType.Default,
                    PrimitiveKind.Double => DoubleType.Default,
                    PrimitiveKind.Date => Date32Type.Default,
                    PrimitiveKind.Time => from is Time32Type or Time64Type ? from : new Time64Type(TimeUnit.Microsecond),
                    PrimitiveKind.Timestamp => new TimestampType(TimeUnit.Microsecond, (string?)null),
                    PrimitiveKind.TimestampTz => new TimestampType(TimeUnit.Microsecond, "UTC"),
                    PrimitiveKind.TimestampNs => new TimestampType(TimeUnit.Nanosecond, (string?)null),
                    PrimitiveKind.TimestampTzNs => new TimestampType(TimeUnit.Nanosecond, "UTC"),
                    PrimitiveKind.Decimal => new Decimal128Type(p.Precision, p.Scale),
                    PrimitiveKind.String => from is StringType or LargeStringType or StringViewType ? from : StringType.Default,
                    PrimitiveKind.Binary => from is BinaryType or LargeBinaryType or BinaryViewType ? from : BinaryType.Default,
                    PrimitiveKind.Fixed => new FixedSizeBinaryType(p.Length),
                    PrimitiveKind.Uuid => new FixedSizeBinaryType(16),
                    PrimitiveKind.Geometry or PrimitiveKind.Geography => from is BinaryType or LargeBinaryType or BinaryViewType ? from : BinaryType.Default,
                    PrimitiveKind.Variant => from as StructType ?? new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true)]),
                    _ => throw new IcebergException($"The table's type {p} is not one this writer writes."),
                };
            default:
                throw new IcebergException($"The table's type {table} is not one this writer writes.");
        }
    }

    /// <summary>The write defaults of a column and the fields below it, as values of the Arrow type it is written as; null when it has none.</summary>
    public static ArrowDefaults? WriteDefaults(IcebergField field, IArrowType type, string location)
    {
        List<ColumnDefault> defaults = IcebergDefaults.Write(new IcebergStruct([field]));
        if (defaults.Count == 0) return null;
        try
        {
            return ColumnDefaults.Build(defaults, new Schema([new Field(field.Name, type, true)], null), static _ => null,
                $"The write defaults of the table at {location}");
        }
        catch (ArgumentException e)
        {
            throw new IcebergException(e.Message, e);
        }
    }
}

/// <summary>
/// A batch converted before it is written (<see cref="Batch"/>): the arrays it converted are its own (disposed with it),
/// the others are the source's (<see cref="Source"/>, disposed by its owner after it).
/// </summary>
internal sealed class ReshapedBatch(RecordBatch source, RecordBatch batch, IArrowArray[] converted) : IDisposable
{
    public RecordBatch Source { get; } = source;

    public RecordBatch Batch { get; } = batch;

    public void Dispose()
    {
        foreach (IArrowArray array in converted) array.Dispose();
    }
}
