using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// The engine's columns and Iceberg's: the rows aligned to a table's columns (by name, cast where no value changes),
/// the Iceberg type of an engine type, the engine type a column is written from, and the writer schema with field ids.
/// </summary>
internal static class IcebergWriteColumns
{
    // ------------------------------------------------------------------ rows into the table's columns

    /// <summary>
    /// The columns a table's data files hold: its schema without its top-level columns of the unknown type (always null,
    /// never stored: Iceberg's format version 3 leaves them out of data files).
    /// </summary>
    /// <exception cref="IcebergException">An unknown column inside a struct, list or map (not written yet).</exception>
    internal static IcebergSchema Written(IcebergSchema schema)
    {
        foreach (IcebergField f in schema.Fields)
        {
            if (f.Type is not IcebergPrimitive && HoldsUnknown(f.Type))
                throw new IcebergException($"The table's column '{f.Name}' holds a field of the unknown type inside it, which this writer does not write yet.");
        }
        return schema.Fields.Any(static f => f.Type is IcebergPrimitive { Kind: PrimitiveKind.Unknown })
            ? schema with { Struct = new IcebergStruct([.. schema.Fields.Where(static f => f.Type is not IcebergPrimitive { Kind: PrimitiveKind.Unknown })]) }
            : schema;

        static bool HoldsUnknown(IcebergType type) => type switch
        {
            IcebergPrimitive p => p.Kind == PrimitiveKind.Unknown,
            IcebergStruct s => s.Fields.Any(f => HoldsUnknown(f.Type)),
            IcebergList l => HoldsUnknown(l.Element),
            IcebergMap m => HoldsUnknown(m.Key) || HoldsUnknown(m.Value),
            _ => false,
        };
    }

    /// <summary>
    /// The rows as the table's columns (<see cref="Written"/>: unknown ones left out), in its order, cast where no value
    /// changes; <paramref name="rows"/> consumed. A column the engine cannot shape (struct fields matched by name, fixed
    /// and uuid values, variants and geospatial values, which go as given and are tagged as the table's type when written)
    /// comes as given, marked in <paramref name="reshaped"/> (by the written columns): <see cref="Reshaper"/> converts it
    /// as it is written.
    /// </summary>
    internal static LazyFrameHandle Aligned(LazyFrameHandle rows, IcebergSchema schema, string location, out bool[] reshaped)
    {
        IcebergSchema written = Written(schema);
        reshaped = new bool[written.Fields.Count];
        Dictionary<string, IcebergType> given = new(StringComparer.Ordinal);
        try
        {
            foreach (var (name, type) in PolarsSchemaExtractor.GetFields(rows))
            {
                using (type)
                    given[name] = IcebergTypeOf(type, name);
            }
            foreach (string extra in given.Keys.Where(k => schema.Fields.All(f => f.Name != k)))
                throw new IcebergException($"The rows have a column '{extra}' the table at {location} lacks (its columns: {string.Join(", ", schema.Fields.Select(f => f.Name))}).");
            foreach (IcebergField unknown in schema.Fields.Where(static f => f.Type is IcebergPrimitive { Kind: PrimitiveKind.Unknown }))
            {
                if (given.TryGetValue(unknown.Name, out IcebergType? data) && data is not IcebergPrimitive { Kind: PrimitiveKind.Unknown })
                    throw new IcebergException($"The table's column '{unknown.Name}' is of the unknown type, whose values are all null (no data file holds "
                                               + $"them); the rows give it {data} values: leave the column out of the rows.");
            }
            var columns = new ExprHandle[written.Fields.Count];
            for (int i = 0; i < columns.Length; i++)
            {
                IcebergField field = written.Fields[i];
                ExprHandle value;
                bool present = given.TryGetValue(field.Name, out IcebergType? data);
                if (present && data is IcebergPrimitive { Kind: PrimitiveKind.Unknown } && field.Required)
                    throw new IcebergException($"The rows' column '{field.Name}' holds nulls only (the null type); the table at {location} requires its values.");
                if (data is not null and not IcebergPrimitive { Kind: PrimitiveKind.Unknown })
                {
                    CheckFits(data, field.Type, field.Name);
                    if (NeedsReshape(field.Type, data))
                    {
                        reshaped[i] = true;
                        columns[i] = PolarsWrapper.Col(field.Name);
                        continue;
                    }
                    value = PolarsWrapper.Col(field.Name);
                }
                else if (!present && WriteDefault(field, location) is { } filled)
                {
                    // Format version 3's write default: the value of a column the rows lack (a column of nulls given stays null).
                    value = filled;
                    reshaped[i] = HoldsFixedBytes(field.Type);
                }
                else if (field.Required)
                {
                    throw new IcebergException($"The rows lack the column '{field.Name}', which the table at {location} requires (and has no write default to fill in).");
                }
                else
                {
                    value = PolarsWrapper.LitNull();
                    // Nulls of fixed and uuid values are written as such too (the engine has binaries only).
                    reshaped[i] = HoldsFixedBytes(field.Type) || HoldsTagged(field.Type);
                }
                using DataTypeHandle engine = EngineType(field.Type, field.Name);
                columns[i] = PolarsWrapper.Alias(PolarsWrapper.ExprCast(value, PolarsWrapper.DataTypeExprFromDataType(engine), strict: true, wrapNumerical: false), field.Name);
            }
            return PolarsWrapper.LazySelect(rows, columns);
        }
        catch
        {
            rows.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Refuses data of a type the table's column cannot take without changing values (or meaning). Struct fields match
    /// by name (case-sensitive, any order): a field the table lacks is refused, one the table requires must be there, an
    /// optional one missing is written null. A fixed column takes binaries (of its length, checked as written), a uuid
    /// column binaries (16 bytes) or text (8-4-4-4-12 hexadecimal digits).
    /// </summary>
    internal static void CheckFits(IcebergType data, IcebergType table, string column)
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
    internal static bool NeedsReshape(IcebergType table, IcebergType data) => (table, data) switch
    {
        (IcebergPrimitive { Kind: PrimitiveKind.Fixed or PrimitiveKind.Uuid or PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography }, _) => true,
        (IcebergStruct t, IcebergStruct d) => !t.Fields.Select(f => f.Name).SequenceEqual(d.Fields.Select(f => f.Name), StringComparer.Ordinal)
                                              || t.Fields.Zip(d.Fields).Any(p => NeedsReshape(p.First.Type, p.Second.Type)),
        (IcebergList t, IcebergList d) => NeedsReshape(t.Element, d.Element),
        (IcebergMap t, IcebergMap d) => NeedsReshape(t.Key, d.Key) || NeedsReshape(t.Value, d.Value),
        _ => false,
    };

    /// <summary>Whether a type holds variants or geospatial values at any depth (written as given, tagged as the table's type).</summary>
    private static bool HoldsTagged(IcebergType type) => type switch
    {
        IcebergPrimitive p => p.Kind is PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography,
        IcebergStruct s => s.Fields.Any(f => HoldsTagged(f.Type)),
        IcebergList l => HoldsTagged(l.Element),
        IcebergMap m => HoldsTagged(m.Key) || HoldsTagged(m.Value),
        _ => false,
    };

    /// <summary>Whether a type holds fixed or uuid values at any depth.</summary>
    private static bool HoldsFixedBytes(IcebergType type) => type switch
    {
        IcebergPrimitive p => p.Kind is PrimitiveKind.Fixed or PrimitiveKind.Uuid,
        IcebergStruct s => s.Fields.Any(f => HoldsFixedBytes(f.Type)),
        IcebergList l => HoldsFixedBytes(l.Element),
        IcebergMap m => HoldsFixedBytes(m.Key) || HoldsFixedBytes(m.Value),
        _ => false,
    };

    /// <summary>A variant's storage: the struct of its metadata and value binaries.</summary>
    private static DataTypeHandle VariantStorage()
    {
        using DataTypeHandle metadata = PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary), value = PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary);
        return PolarsWrapper.NewStructType(["metadata", "value"], [metadata, value]);
    }

    /// <summary>
    /// A value cast to a table column's type (<see cref="EngineType"/>); a variant or geospatial value as its storage
    /// (<see cref="Storage"/>: the writer tags it as the table's type), so that values of either form (a column read, JSON
    /// text, well-known binaries, nulls) meet in one expression.
    /// </summary>
    internal static ExprHandle CastTo(ExprHandle value, IcebergType type, string column)
    {
        if (type is IcebergPrimitive { Kind: PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography } tagged) return Storage(value, tagged, column);
        using DataTypeHandle engine = EngineType(type, column);
        return PolarsWrapper.ExprCast(value, PolarsWrapper.DataTypeExprFromDataType(engine), strict: true, wrapNumerical: false);
    }

    /// <summary>
    /// A variant or geospatial value as its storage, by a function of the engine over each chunk: a variant (its struct
    /// of metadata and value binaries) as it is, JSON text encoded as Spark's parse_json encodes it; well-known binaries
    /// as they are; nulls as they are. Extension types are dropped (the writer tags the table's).
    /// </summary>
    private static ExprHandle Storage(ExprHandle value, IcebergPrimitive type, string column)
    {
        bool variant = type.Kind == PrimitiveKind.Variant;
        using DataTypeHandle output = variant ? VariantStorage() : PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary);
        return PolarsWrapper.MapMany(value, [], arrays => variant ? Variants(arrays[0], column) : Binaries(arrays[0], column), output);

        static IArrowArray Variants(IArrowArray array, string column)
        {
            switch (array)
            {
                case StructArray or NullArray: // nulls only: the engine takes them as nulls of the storage
                    return array;
                case StringArray or LargeStringArray or StringViewArray:
                {
                    using var parser = new Kaminari.Sazanami.Variants.VariantJsonParser();
                    try
                    {
                        return parser.ParseColumn(array);
                    }
                    catch (FormatException e)
                    {
                        // Relayed through the engine: the caller sees this exception, not the engine's.
                        throw ManagedErrorRelay.Capture(new IcebergException($"The value written to the variant column '{column}' is text that is not a variant: {e.Message}", e));
                    }
                }
                default:
                    throw ManagedErrorRelay.Capture(new IcebergException($"The value written to the variant column '{column}' is of type {array.Data.DataType.Name}: give a variant or JSON text."));
            }
        }

        static IArrowArray Binaries(IArrowArray array, string column) => array switch
        {
            BinaryArray or LargeBinaryArray or BinaryViewArray or NullArray => array,
            _ => throw ManagedErrorRelay.Capture(new IcebergException($"The value written to the geospatial column '{column}' is of type {array.Data.DataType.Name}: give well-known binaries.")),
        };
    }

    /// <summary>Whether a column's values meet in expressions as their storage (<see cref="CastTo"/>): variants and geospatial values.</summary>
    internal static bool Tagged(IcebergType type) => type is IcebergPrimitive { Kind: PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography };

    /// <summary>The engine type a table column is written from (timestamps in microseconds; with a time zone, in UTC; fixed and uuid values as binaries).</summary>
    /// <exception cref="IcebergException">A type this writer does not write yet.</exception>
    internal static DataTypeHandle EngineType(IcebergType type, string column)
    {
        switch (type)
        {
            case IcebergPrimitive p:
                return p.Kind switch
                {
                    PrimitiveKind.Boolean => PolarsWrapper.NewPrimitiveType((int)PlDataType.Boolean),
                    PrimitiveKind.Int => PolarsWrapper.NewPrimitiveType((int)PlDataType.Int32),
                    PrimitiveKind.Long => PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64),
                    PrimitiveKind.Float => PolarsWrapper.NewPrimitiveType((int)PlDataType.Float32),
                    PrimitiveKind.Double => PolarsWrapper.NewPrimitiveType((int)PlDataType.Float64),
                    PrimitiveKind.String => PolarsWrapper.NewPrimitiveType((int)PlDataType.String),
                    PrimitiveKind.Binary or PrimitiveKind.Fixed or PrimitiveKind.Uuid => PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary),
                    PrimitiveKind.Date => PolarsWrapper.NewPrimitiveType((int)PlDataType.Date),
                    PrimitiveKind.Time => PolarsWrapper.NewPrimitiveType((int)PlDataType.Time),
                    PrimitiveKind.Timestamp => PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Microseconds, null),
                    PrimitiveKind.TimestampTz => PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Microseconds, "UTC"),
                    PrimitiveKind.TimestampNs => PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Nanoseconds, null),
                    PrimitiveKind.TimestampTzNs => PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Nanoseconds, "UTC"),
                    PrimitiveKind.Decimal => PolarsWrapper.NewDecimalType(p.Precision, p.Scale),
                    // Their storage: the writer tags them as the table's type.
                    PrimitiveKind.Geometry or PrimitiveKind.Geography => PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary),
                    PrimitiveKind.Variant => VariantStorage(),
                    // Nulls only (an unknown column is left out of the files written).
                    PrimitiveKind.Unknown => PolarsWrapper.NewPrimitiveType((int)PlDataType.Null),
                    _ => throw new IcebergException($"The table's column '{column}' is of type {p}, which this writer does not write yet."),
                };
            case IcebergList l:
            {
                using DataTypeHandle inner = EngineType(l.Element, column + "[]");
                return PolarsWrapper.NewListType(inner);
            }
            case IcebergMap m:
            {
                using DataTypeHandle key = EngineType(m.Key, column + ".key");
                using DataTypeHandle value = EngineType(m.Value, column + ".value");
                return PolarsWrapper.NewMapType(key, value);
            }
            case IcebergStruct s:
            {
                DataTypeHandle[] types = [.. s.Fields.Select(f => EngineType(f.Type, $"{column}.{f.Name}"))];
                try
                {
                    return PolarsWrapper.NewStructType([.. s.Fields.Select(f => f.Name)], types);
                }
                finally
                {
                    foreach (DataTypeHandle t in types) t.Dispose();
                }
            }
            default:
                throw new IcebergException($"The table's column '{column}' is of type {type}, which this writer does not write.");
        }
    }

    /// <summary>
    /// The schema the data files are written with: the rows' (the table's columns, in its order), each field with its
    /// id and required-ness, at any depth (struct fields, list elements, map keys and values).
    /// </summary>
    internal static (Apache.Arrow.Schema Schema, IReadOnlySet<string>? Maps) WriterSchema(Apache.Arrow.Schema exported, IcebergSchema table)
    {
        List<Apache.Arrow.Field> fields = [.. exported.FieldsList];
        for (int i = 0; i < fields.Count && i < table.Fields.Count; i++)
            fields[i] = With(fields[i], table.Fields[i].Type, table.Fields[i].Id, table.Fields[i].Required);
        return (new Apache.Arrow.Schema(fields, null), null);

        static Apache.Arrow.Field With(Apache.Arrow.Field field, IcebergType type, int id, bool required)
        {
            Apache.Arrow.Types.IArrowType arrow = (type, field.DataType) switch
            {
                (IcebergStruct s, Apache.Arrow.Types.StructType st) => new Apache.Arrow.Types.StructType(
                    [.. st.Fields.Select((child, i) => i < s.Fields.Count ? With(child, s.Fields[i].Type, s.Fields[i].Id, s.Fields[i].Required) : child)]),
                (IcebergList l, Apache.Arrow.Types.ListType lt) => new Apache.Arrow.Types.ListType(With(lt.ValueField, l.Element, l.ElementId, l.ElementRequired)),
                (IcebergList l, Apache.Arrow.Types.LargeListType lt) => new Apache.Arrow.Types.LargeListType(With(lt.ValueField, l.Element, l.ElementId, l.ElementRequired)),
                (IcebergMap m, Apache.Arrow.Types.MapType mt) => new Apache.Arrow.Types.MapType(
                    With(mt.KeyField, m.Key, m.KeyId, true), With(mt.ValueField, m.Value, m.ValueId, m.ValueRequired), mt.KeySorted),
                // An unshredded variant's metadata and value are required (as Spark writes them; the engine says nullable).
                (IcebergPrimitive { Kind: PrimitiveKind.Variant }, Apache.Arrow.Types.StructType vt) => new Apache.Arrow.Types.StructType(
                    [.. vt.Fields.Select(static c => c.Name is "metadata" or "value" ? new Apache.Arrow.Field(c.Name, c.DataType, false, c.HasMetadata ? c.Metadata : null) : c)]),
                _ => field.DataType,
            };
            Dictionary<string, string>? metadata = field.HasMetadata ? new(field.Metadata) : null;
            // A uuid's 16 bytes are written as Parquet's UUID (as Spark writes them).
            if (type is IcebergPrimitive { Kind: PrimitiveKind.Uuid } && arrow is Apache.Arrow.Types.FixedSizeBinaryType { ByteWidth: 16 } && Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.IsFixedBinary(arrow))
                (metadata ??= [])["ARROW:extension:name"] = "arrow.uuid";
            // Variants and geospatial values as the table's type says (whatever the rows' extension said): VARIANT,
            // GEOMETRY or GEOGRAPHY with the table's CRS and edges.
            if (type is IcebergPrimitive { Kind: PrimitiveKind.Variant })
            {
                (metadata ??= [])["ARROW:extension:name"] = "arrow.parquet.variant";
                metadata.Remove("ARROW:extension:metadata");
            }
            else if (type is IcebergPrimitive { Kind: PrimitiveKind.Geometry or PrimitiveKind.Geography } geo)
            {
                (metadata ??= [])["ARROW:extension:name"] = Kaminari.Sazanami.Geo.GeoArrowWkb.ExtensionName;
                metadata["ARROW:extension:metadata"] = IcebergGeo.ExtensionMetadata(geo);
            }
            return Kaminari.Sazanami.Arrow.TypeSystem.ArrowFieldIds.With(new Apache.Arrow.Field(field.Name, arrow, !required, metadata), id);
        }
    }

    // ------------------------------------------------------------------ columns shaped as they are written

    /// <summary>
    /// The conversion of the chunks written into the table's columns (those <see cref="Aligned"/> marked): struct fields
    /// matched by name into the table's order (missing ones null), fixed values into fixed-size binaries of their
    /// length, uuids into 16 bytes (given as bytes or text); compiled with the first chunk's types. Null when no column needs it.
    /// </summary>
    /// <exception cref="IcebergException">A chunk's column cannot be converted (a value that does not fit, as it is written).</exception>
    internal static Func<RecordBatch, ManagedSink.ReshapedBatch>? Reshaper(IcebergSchema schema, bool[] reshaped, string location)
    {
        if (!reshaped.Contains(true)) return null;
        var compiled = new (IArrowType From, Kaminari.Sazanami.Arrow.Compute.ArrowConversion Conversion)?[schema.Fields.Count];
        return chunk =>
        {
            IArrowArray[] arrays = [.. chunk.Arrays];
            List<Apache.Arrow.Field> fields = [.. chunk.Schema.FieldsList];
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
                        using (var parser = new Kaminari.Sazanami.Variants.VariantJsonParser())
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
                        fields[i] = new Apache.Arrow.Field(fields[i].Name, variants.Data.DataType, fields[i].IsNullable, fields[i].HasMetadata ? fields[i].Metadata : null);
                        continue;
                    }
                    if (compiled[i] is not { } c || !ReferenceEquals(c.From, from) && !Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.SameType(c.From, from))
                        compiled[i] = c = (from, Compile(field, from, location));
                    IArrowArray array = c.Conversion.Convert(arrays[i]);
                    if (!ReferenceEquals(array, arrays[i])) converted.Add(array);
                    arrays[i] = array;
                    fields[i] = new Apache.Arrow.Field(fields[i].Name, c.Conversion.Target, fields[i].IsNullable, fields[i].HasMetadata ? fields[i].Metadata : null);
                }
            }
            catch (Kaminari.Sazanami.Arrow.Compute.ArrowValueException e)
            {
                foreach (IArrowArray array in converted) array.Dispose();
                throw new IcebergException($"The column '{e.Path}' {e.Message}: the table at {location} cannot take it.", e);
            }
            catch
            {
                foreach (IArrowArray array in converted) array.Dispose();
                throw;
            }
            return new ManagedSink.ReshapedBatch(chunk, new RecordBatch(new Apache.Arrow.Schema(fields, chunk.Schema.Metadata), arrays, chunk.Length), [.. converted]);
        };

        static Kaminari.Sazanami.Arrow.Compute.ArrowConversion Compile(IcebergField field, IArrowType from, string location)
        {
            HashSet<string> uuids = new(StringComparer.Ordinal);
            Uuids(field.Type, field.Name, uuids);
            var rules = new Kaminari.Sazanami.Arrow.Compute.ArrowConversionRules(InsertMissingFields: true, FixedBytes: true, UuidPaths: uuids);
            IArrowType target = Target(field.Type, from);
            // Struct fields the rows lack take their write defaults (nulls where none).
            if (Kaminari.Sazanami.Arrow.Compute.ArrowWidening.TryCompile(from, target, rules, field.Name, out var conversion, out var error,
                    Defaults(field, target, location)?.Field(field.Name)))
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
    internal static IArrowType Target(IcebergType table, IArrowType? from)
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
                    return new Apache.Arrow.Field(f.Name, Target(f.Type, at >= 0 ? given!.Fields[at].DataType : null), nullable: true);
                })]);
            }
            case IcebergList l:
            {
                IArrowType element = Target(l.Element, from is ListType or LargeListType or ListViewType or LargeListViewType
                    ? Kaminari.Sazanami.Arrow.Compute.ArrowWidening.ListElement(from) : null);
                return from is ListType or LargeListType or ListViewType or LargeListViewType
                    ? Kaminari.Sazanami.Arrow.Compute.ArrowWidening.WithElement(from, from, element)
                    : new ListType(new Apache.Arrow.Field("element", element, nullable: true));
            }
            case IcebergMap m:
            {
                var given = from as MapType;
                return new MapType(new Apache.Arrow.Field(given?.KeyField.Name ?? "key", Target(m.Key, given?.KeyField.DataType), nullable: false),
                    new Apache.Arrow.Field(given?.ValueField.Name ?? "value", Target(m.Value, given?.ValueField.DataType), nullable: true), given?.KeySorted ?? false);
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
                    PrimitiveKind.Time => from is Time32Type or Time64Type ? from : new Time64Type(Apache.Arrow.Types.TimeUnit.Microsecond),
                    PrimitiveKind.Timestamp => new TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, (string?)null),
                    PrimitiveKind.TimestampTz => new TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, "UTC"),
                    PrimitiveKind.TimestampNs => new TimestampType(Apache.Arrow.Types.TimeUnit.Nanosecond, (string?)null),
                    PrimitiveKind.TimestampTzNs => new TimestampType(Apache.Arrow.Types.TimeUnit.Nanosecond, "UTC"),
                    PrimitiveKind.Decimal => new Decimal128Type(p.Precision, p.Scale),
                    PrimitiveKind.String => from is StringType or LargeStringType or StringViewType ? from : StringType.Default,
                    PrimitiveKind.Binary => from is BinaryType or LargeBinaryType or BinaryViewType ? from : BinaryType.Default,
                    PrimitiveKind.Fixed => new FixedSizeBinaryType(p.Length),
                    PrimitiveKind.Uuid => new FixedSizeBinaryType(16),
                    PrimitiveKind.Geometry or PrimitiveKind.Geography => from is BinaryType or LargeBinaryType or BinaryViewType ? from : BinaryType.Default,
                    PrimitiveKind.Variant => from as StructType ?? new StructType([new Apache.Arrow.Field("metadata", BinaryType.Default, false), new Apache.Arrow.Field("value", BinaryType.Default, true)]),
                    _ => throw new IcebergException($"The table's type {p} is not one this writer writes."),
                };
            default:
                throw new IcebergException($"The table's type {table} is not one this writer writes.");
        }
    }

    // ------------------------------------------------------------------ write defaults

    /// <summary>
    /// A column's write default (format version 3: the value writers fill in where rows lack the column) as a literal of
    /// the engine type it is written from (fixed and uuid values as binaries); null when it has none, or a null one.
    /// </summary>
    /// <exception cref="IcebergException">The default is not a value of the column's type, or of a type this writer fills in.</exception>
    internal static ExprHandle? WriteDefault(IcebergField field, string location)
    {
        if (field.WriteDefault is null or "null") return null;
        IArrowType type = LiteralType(field.Type, field.Name);
        if (Defaults(field, type, location)?.Field(field.Name)?.ScalarFor(type) is not { } scalar) return null;
        using IArrowArray array = Kaminari.Sazanami.Arrow.Builders.ConstantArrays.Of(scalar, 1);
        return PolarsWrapper.First(PolarsWrapper.Lit(Polars.NET.Core.Arrow.ArrowFfiBridge.ImportSeries(field.Name, array)), ignoreNulls: false);
    }

    /// <summary>The write defaults of a column and the fields below it, as values of the Arrow type it is written as; null when it has none.</summary>
    private static Kaminari.Sazanami.Arrow.Compute.ArrowDefaults? Defaults(IcebergField field, IArrowType type, string location)
    {
        List<ColumnDefault> defaults = Kaminari.Seseragi.Lakehouse.Iceberg.Scan.IcebergDefaults.Write(new IcebergStruct([field]));
        if (defaults.Count == 0) return null;
        try
        {
            return ColumnDefaults.Build(defaults, new Apache.Arrow.Schema([new Apache.Arrow.Field(field.Name, type, true)], null), static _ => null,
                $"The write defaults of the table at {location}");
        }
        catch (ArgumentException e)
        {
            throw new IcebergException(e.Message, e);
        }
    }

    /// <summary>The Arrow type of the engine's values of a column (<see cref="EngineType"/>): what a literal of its write default is made as.</summary>
    private static IArrowType LiteralType(IcebergType type, string column) => type switch
    {
        IcebergStruct s => new StructType([.. s.Fields.Select(f => new Apache.Arrow.Field(f.Name, LiteralType(f.Type, $"{column}.{f.Name}"), nullable: true))]),
        IcebergPrimitive { Kind: PrimitiveKind.Binary or PrimitiveKind.Fixed or PrimitiveKind.Uuid } => BinaryType.Default,
        IcebergPrimitive { Kind: PrimitiveKind.Time } => new Time64Type(Apache.Arrow.Types.TimeUnit.Nanosecond),
        IcebergPrimitive { Kind: PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography or PrimitiveKind.Unknown } p =>
            throw new IcebergException($"The table's column '{column}' of type {p} has a write default, which a column of the type cannot have: its default is null."),
        _ => Target(type, null),
    };

    // ------------------------------------------------------------------ types

    /// <summary>The columns of a schema as Iceberg fields (ids to be assigned), every one optional.</summary>
    internal static IcebergStruct Columns(SchemaHandle schema)
    {
        ulong count = PolarsWrapper.GetSchemaLen(schema);
        var fields = new IcebergField[count];
        for (ulong i = 0; i < count; i++)
        {
            PolarsWrapper.GetSchemaFieldAt(schema, i, out string? name, out DataTypeHandle type);
            using (type)
                fields[i] = new IcebergField(0, name ?? "", false, IcebergTypeOf(type, name ?? ""));
        }
        return new IcebergStruct(fields);
    }

    /// <summary>
    /// The Iceberg type that holds an engine type's values without loss; types it would lose values of are refused
    /// (nothing is converted with loss behind the caller's back): unsigned 64-bit integers, durations, 128-bit integers.
    /// Format version 3's types: nanosecond timestamps are timestamp_ns (timestamptz_ns with a zone), the null type
    /// unknown, the extensions <c>arrow.parquet.variant</c> variant and <c>geoarrow.wkb</c> geometry (geography when its
    /// metadata names edges, <see cref="IcebergGeo.OfExtension"/>).
    /// </summary>
    /// <exception cref="IcebergException">No such type.</exception>
    internal static IcebergType IcebergTypeOf(DataTypeHandle type, string column)
    {
        PlDataType kind = PolarsWrapper.GetDataTypeKind(type);
        switch (kind)
        {
            case PlDataType.Boolean: return IcebergPrimitive.Boolean;
            case PlDataType.Int8 or PlDataType.Int16 or PlDataType.Int32 or PlDataType.UInt8 or PlDataType.UInt16: return IcebergPrimitive.Int;
            case PlDataType.Int64 or PlDataType.UInt32: return IcebergPrimitive.Long;
            case PlDataType.Float16 or PlDataType.Float32: return IcebergPrimitive.Float;
            case PlDataType.Float64: return IcebergPrimitive.Double;
            case PlDataType.String or PlDataType.Categorical or PlDataType.Enum: return IcebergPrimitive.String;
            case PlDataType.Binary: return IcebergPrimitive.Binary;
            case PlDataType.Date: return IcebergPrimitive.Date;
            case PlDataType.Time: return IcebergPrimitive.Time;
            case PlDataType.Datetime:
            {
                // Nanoseconds keep theirs (timestamp_ns, format version 3); milliseconds and microseconds are microseconds.
                bool zoned = !string.IsNullOrEmpty(PolarsWrapper.GetTimeZone(type));
                return PolarsWrapper.GetTimeUnit(type) == PlTimeUnit.Nanoseconds
                    ? zoned ? IcebergPrimitive.TimestampTzNs : IcebergPrimitive.TimestampNs
                    : zoned ? IcebergPrimitive.TimestampTz : IcebergPrimitive.Timestamp;
            }
            case PlDataType.Decimal:
            {
                PolarsWrapper.GetDecimalInfo(type, out int precision, out int scale);
                if (precision > 38) throw new IcebergException($"The column '{column}' has decimal precision {precision}; Iceberg allows up to 38.");
                return new IcebergPrimitive(PrimitiveKind.Decimal, Precision: precision, Scale: scale);
            }
            case PlDataType.List or PlDataType.Array:
            {
                using DataTypeHandle inner = PolarsWrapper.GetInnerType(type);
                return new IcebergList(0, false, IcebergTypeOf(inner, $"{column}[]"));
            }
            case PlDataType.Map:
            {
                using DataTypeHandle key = PolarsWrapper.GetMapKeyType(type);
                using DataTypeHandle value = PolarsWrapper.GetMapValueType(type);
                return new IcebergMap(0, IcebergTypeOf(key, $"{column}.key"), 0, false, IcebergTypeOf(value, $"{column}.value"));
            }
            case PlDataType.Struct:
            {
                ulong count = PolarsWrapper.GetStructLen(type);
                var fields = new IcebergField[count];
                for (ulong i = 0; i < count; i++)
                {
                    PolarsWrapper.GetStructField(type, i, out string name, out DataTypeHandle fieldType);
                    using (fieldType)
                        fields[i] = new IcebergField(0, name, false, IcebergTypeOf(fieldType, $"{column}.{name}"));
                }
                return new IcebergStruct(fields);
            }
            case PlDataType.Extension:
            {
                string name = PolarsWrapper.DataTypeGetExtensionName(type);
                return name switch
                {
                    "arrow.parquet.variant" => IcebergPrimitive.Variant,
                    Kaminari.Sazanami.Geo.GeoArrowWkb.ExtensionName => IcebergGeo.OfExtension(PolarsWrapper.DataTypeGetExtensionMetadata(type), column),
                    _ => throw new IcebergException($"The column '{column}' is of the extension type '{name}', which this writer has no Iceberg type for: "
                                                    + "write its storage (Ext.Storage()), or a variant (arrow.parquet.variant) or well-known binaries (geoarrow.wkb)."),
                };
            }
            // A column of nulls only: format version 3's unknown type (or nulls of any column's type when written to one).
            case PlDataType.Null:
                return IcebergPrimitive.UnknownType;
            case PlDataType.UInt64:
                throw new IcebergException($"The column '{column}' holds unsigned 64-bit integers, which no Iceberg type holds without loss: cast it to "
                                           + "Int64 (values above Int64.MaxValue fail the cast) or Decimal(20, 0).");
            default:
                throw new IcebergException($"The column '{column}' has the type {PolarsWrapper.GetDataTypeString(type)}, which this writer has no "
                                           + "Iceberg type for.");
        }
    }
}
