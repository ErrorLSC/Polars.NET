using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// The engine's columns and Iceberg's: the rows aligned to a table's columns (by name, cast where no value changes, as
/// <see cref="ColumnFit"/> says), the Iceberg type of an engine type and the engine type a column is written from.
/// </summary>
internal static class IcebergWriteColumns
{
    // ------------------------------------------------------------------ rows into the table's columns

    /// <summary>
    /// The rows as the table's columns (<see cref="WriterSchema.Columns"/>: unknown ones left out), in its order, cast where no value
    /// changes; <paramref name="rows"/> consumed. A column the engine cannot shape (struct fields matched by name, fixed
    /// and uuid values, variants and geospatial values, which go as given and are tagged as the table's type when written)
    /// comes as given, marked in <paramref name="reshaped"/> (by the written columns): <see cref="ColumnFit.Reshaper"/> converts it
    /// as it is written.
    /// </summary>
    internal static LazyFrameHandle Aligned(LazyFrameHandle rows, IcebergSchema schema, string location, out bool[] reshaped)
    {
        IcebergSchema written = WriterSchema.Columns(schema);
        reshaped = new bool[written.Fields.Count];
        Dictionary<string, IcebergType> given = new(StringComparer.Ordinal);
        try
        {
            foreach (var (name, type) in PolarsSchemaExtractor.GetFields(rows))
            {
                using (type)
                    given[name] = IcebergTypeOf(type, name);
            }
            ColumnFit.CheckNames(given, schema, location);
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
                    ColumnFit.CheckFits(data, field.Type, field.Name);
                    if (ColumnFit.NeedsReshape(field.Type, data))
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
                    reshaped[i] = ColumnFit.HoldsFixedBytes(field.Type);
                }
                else if (field.Required)
                {
                    throw new IcebergException($"The rows lack the column '{field.Name}', which the table at {location} requires (and has no write default to fill in).");
                }
                else
                {
                    value = PolarsWrapper.LitNull();
                    // Nulls of fixed and uuid values are written as such too (the engine has binaries only).
                    reshaped[i] = ColumnFit.HoldsFixedBytes(field.Type) || ColumnFit.HoldsTagged(field.Type);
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
        if (ColumnFit.WriteDefaults(field, type, location)?.Field(field.Name)?.ScalarFor(type) is not { } scalar) return null;
        using IArrowArray array = Kaminari.Sazanami.Arrow.Builders.ConstantArrays.Of(scalar, 1);
        return PolarsWrapper.First(PolarsWrapper.Lit(Polars.NET.Core.Arrow.ArrowFfiBridge.ImportSeries(field.Name, array)), ignoreNulls: false);
    }

    /// <summary>The Arrow type of the engine's values of a column (<see cref="EngineType"/>): what a literal of its write default is made as.</summary>
    private static IArrowType LiteralType(IcebergType type, string column) => type switch
    {
        IcebergStruct s => new StructType([.. s.Fields.Select(f => new Apache.Arrow.Field(f.Name, LiteralType(f.Type, $"{column}.{f.Name}"), nullable: true))]),
        IcebergPrimitive { Kind: PrimitiveKind.Binary or PrimitiveKind.Fixed or PrimitiveKind.Uuid } => BinaryType.Default,
        IcebergPrimitive { Kind: PrimitiveKind.Time } => new Time64Type(Apache.Arrow.Types.TimeUnit.Nanosecond),
        IcebergPrimitive { Kind: PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography or PrimitiveKind.Unknown } p =>
            throw new IcebergException($"The table's column '{column}' of type {p} has a write default, which a column of the type cannot have: its default is null."),
        _ => ColumnFit.Target(type, null),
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
