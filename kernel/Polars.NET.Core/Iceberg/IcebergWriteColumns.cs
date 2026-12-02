using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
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
    /// The rows as the table's columns, in its order, cast where no value changes; <paramref name="rows"/> consumed.
    /// A column the engine cannot shape (struct fields matched by name, fixed and uuid values) comes as given, marked in
    /// <paramref name="reshaped"/>: <see cref="Reshaper"/> converts it as it is written.
    /// </summary>
    internal static LazyFrameHandle Aligned(LazyFrameHandle rows, IcebergSchema schema, string location, out bool[] reshaped)
    {
        reshaped = new bool[schema.Fields.Count];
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
            var columns = new ExprHandle[schema.Fields.Count];
            for (int i = 0; i < columns.Length; i++)
            {
                IcebergField field = schema.Fields[i];
                ExprHandle value;
                if (given.TryGetValue(field.Name, out IcebergType? data))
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
                else if (field.Required)
                {
                    throw new IcebergException($"The rows lack the column '{field.Name}', which the table at {location} requires.");
                }
                else if (field.WriteDefault is { } writeDefault)
                {
                    // Format version 3's write-default: a writer must write it where rows give no value. Not applied yet.
                    throw new IcebergException($"The rows lack the column '{field.Name}', whose write default ({writeDefault}) the table at {location} asks "
                                               + "writers to fill in, which this writer does not do yet: give the column's values.");
                }
                else
                {
                    value = PolarsWrapper.LitNull();
                    // Nulls of fixed and uuid values are written as such too (the engine has binaries only).
                    reshaped[i] = HoldsFixedBytes(field.Type);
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
                return;
            case (IcebergPrimitive d, IcebergPrimitive t):
                bool fits = d.Kind == t.Kind && (d.Kind != PrimitiveKind.Decimal || (d.Scale == t.Scale && d.Precision <= t.Precision))
                            || (d.Kind, t.Kind) is (PrimitiveKind.Int, PrimitiveKind.Long) or (PrimitiveKind.Float, PrimitiveKind.Double);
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
                    else if (tf.Required)
                        throw new IcebergException($"The struct column '{column}' lacks the field '{tf.Name}', which the table requires (its fields: {string.Join(", ", t.Fields.Select(f => f.Name))}).");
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
        (IcebergPrimitive { Kind: PrimitiveKind.Fixed or PrimitiveKind.Uuid }, _) => true,
        (IcebergStruct t, IcebergStruct d) => !t.Fields.Select(f => f.Name).SequenceEqual(d.Fields.Select(f => f.Name), StringComparer.Ordinal)
                                              || t.Fields.Zip(d.Fields).Any(p => NeedsReshape(p.First.Type, p.Second.Type)),
        (IcebergList t, IcebergList d) => NeedsReshape(t.Element, d.Element),
        (IcebergMap t, IcebergMap d) => NeedsReshape(t.Key, d.Key) || NeedsReshape(t.Value, d.Value),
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
                    PrimitiveKind.Decimal => PolarsWrapper.NewDecimalType(p.Precision, p.Scale),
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
                _ => field.DataType,
            };
            Dictionary<string, string>? metadata = field.HasMetadata ? new(field.Metadata) : null;
            // A uuid's 16 bytes are written as Parquet's UUID (as Spark writes them).
            if (type is IcebergPrimitive { Kind: PrimitiveKind.Uuid } && arrow is Apache.Arrow.Types.FixedSizeBinaryType { ByteWidth: 16 })
                (metadata ??= [])["ARROW:extension:name"] = "arrow.uuid";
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
            if (Kaminari.Sazanami.Arrow.Compute.ArrowWidening.TryCompile(from, Target(field.Type, from), rules, field.Name, out var conversion, out var error))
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
                    PrimitiveKind.Decimal => new Decimal128Type(p.Precision, p.Scale),
                    PrimitiveKind.String => from is StringType or LargeStringType or StringViewType ? from : StringType.Default,
                    PrimitiveKind.Binary => from is BinaryType or LargeBinaryType or BinaryViewType ? from : BinaryType.Default,
                    PrimitiveKind.Fixed => new FixedSizeBinaryType(p.Length),
                    PrimitiveKind.Uuid => new FixedSizeBinaryType(16),
                    _ => throw new IcebergException($"The table's type {p} is not one this writer writes."),
                };
            default:
                throw new IcebergException($"The table's type {table} is not one this writer writes.");
        }
    }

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
    /// (nothing is converted with loss behind the caller's back): unsigned 64-bit integers, nanosecond timestamps
    /// (this writer writes none yet), durations, 128-bit integers and the null type.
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
                if (PolarsWrapper.GetTimeUnit(type) == PlTimeUnit.Nanoseconds)
                    throw new IcebergException($"The column '{column}' holds nanosecond timestamps, which this writer does not write yet: cast it to"
                                               + "microseconds (Datetime(Microseconds)) to write it.");
                return string.IsNullOrEmpty(PolarsWrapper.GetTimeZone(type)) ? IcebergPrimitive.Timestamp : IcebergPrimitive.TimestampTz;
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
            case PlDataType.UInt64:
                throw new IcebergException($"The column '{column}' holds unsigned 64-bit integers, which no Iceberg type holds without loss: cast it to "
                                           + "Int64 (values above Int64.MaxValue fail the cast) or Decimal(20, 0).");
            default:
                throw new IcebergException($"The column '{column}' has the type {PolarsWrapper.GetDataTypeString(type)}, which this writer has no "
                                           + "Iceberg type for.");
        }
    }
}
