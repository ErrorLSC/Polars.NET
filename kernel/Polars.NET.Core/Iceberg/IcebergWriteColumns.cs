using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files;
using Apache.Arrow;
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

    /// <summary>The rows as the table's columns, in its order (see <see cref="Write"/>); <paramref name="rows"/> consumed.</summary>
    internal static LazyFrameHandle Aligned(LazyFrameHandle rows, IcebergSchema schema, string location)
    {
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
                    value = PolarsWrapper.Col(field.Name);
                }
                else if (field.Required)
                {
                    throw new IcebergException($"The rows lack the column '{field.Name}', which the table at {location} requires.");
                }
                else
                {
                    value = PolarsWrapper.LitNull();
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

    /// <summary>Refuses data of a type the table's column cannot take without changing values (or meaning).</summary>
    private static void CheckFits(IcebergType data, IcebergType table, string column)
    {
        switch (data, table)
        {
            case (IcebergPrimitive d, IcebergPrimitive t):
                bool fits = d.Kind == t.Kind && (d.Kind != PrimitiveKind.Decimal || (d.Scale == t.Scale && d.Precision <= t.Precision))
                            || (d.Kind, t.Kind) is (PrimitiveKind.Int, PrimitiveKind.Long) or (PrimitiveKind.Float, PrimitiveKind.Double);
                if (!fits)
                    throw new IcebergException($"The column '{column}' holds {d} values; the table's column is {t}, which cannot take them without changing "
                                               + "them: cast the column first.");
                return;
            case (IcebergStruct d, IcebergStruct t):
                if (!d.Fields.Select(f => f.Name).SequenceEqual(t.Fields.Select(f => f.Name), StringComparer.Ordinal))
                    throw new IcebergException($"The struct column '{column}' has the fields [{string.Join(", ", d.Fields.Select(f => f.Name))}]; the table's has "
                                               + $"[{string.Join(", ", t.Fields.Select(f => f.Name))}], in that order.");
                foreach (var (df, tf) in d.Fields.Zip(t.Fields)) CheckFits(df.Type, tf.Type, $"{column}.{df.Name}");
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

    /// <summary>The engine type a table column is written from (timestamps in microseconds; with a time zone, in UTC).</summary>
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
                    PrimitiveKind.Binary => PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary),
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
            return Kaminari.Sazanami.Arrow.TypeSystem.ArrowFieldIds.With(
                new Apache.Arrow.Field(field.Name, arrow, !required, field.HasMetadata ? field.Metadata : null), id);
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
    /// (format version 2 has none), durations, 128-bit integers and the null type.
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
                    throw new IcebergException($"The column '{column}' holds nanosecond timestamps, which format version 2 has no type for: cast it to "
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
                throw new IcebergException($"The column '{column}' has the type {PolarsWrapper.GetDataTypeString(type)}, which no Iceberg type of "
                                           + "format version 2 holds.");
        }
    }
}
