using Apache.Arrow;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// A table's sort order as the engine's sort: per sort field the value its transform gives (computed as the spec
/// defines it: time transforms from the UTC instant, by floor division; truncation of numbers by floor division by the
/// width, of strings to code points, of binaries to bytes; buckets by Iceberg's hash, batch by batch), its direction and
/// null order. Values compare as Iceberg
/// orders them: strings and binaries by their bytes, NaN after every number (the engine's order).
/// </summary>
internal static class IcebergSortKeys
{
    private const long MicrosPerDay = 86_400_000_000L, MicrosPerHour = 3_600_000_000L;

    /// <summary>
    /// <paramref name="rows"/> (the table's columns, as <see cref="IcebergWriteColumns.Aligned"/> shapes them; consumed)
    /// sorted by the table's default order, and the order's id; the rows as they are and 0 when the table is unsorted or
    /// its order is not one this writer applies (<see cref="SortOrders.Applies"/>: an unknown transform).
    /// </summary>
    internal static (LazyFrameHandle Rows, int OrderId) Sorted(LazyFrameHandle rows, TableMetadata m)
    {
        SortOrder order = SortOrders.Default(m);
        IcebergSchema schema = m.CurrentSchema;
        if (!SortOrders.Applies(order, schema)) return (rows, 0);
        Dictionary<string, IcebergType> given = new(StringComparer.Ordinal);
        foreach (var (name, type) in PolarsSchemaExtractor.GetFields(rows))
        {
            using (type)
                given[name] = IcebergWriteColumns.IcebergTypeOf(type, name);
        }
        ExprHandle[] keys = new ExprHandle[order.Fields.Count];
        try
        {
            for (int i = 0; i < keys.Length; i++) keys[i] = Key(order.Fields[i], schema, given);
            return (PolarsWrapper.LazyFrameSort(rows, keys, [.. order.Fields.Select(static f => f.Descending)], [.. order.Fields.Select(static f => !f.NullsFirst)],
                maintainOrder: false), order.OrderId);
        }
        catch
        {
            foreach (ExprHandle key in keys) key?.Dispose();
            throw;
        }
    }

    /// <summary>
    /// <paramref name="rows"/> (consumed) sorted along the Z-order curve over <paramref name="columns"/>: each row's key
    /// made by <see cref="ZOrdering.Keys"/> from the batches the engine hands over, the rows sorted by it.
    /// </summary>
    internal static LazyFrameHandle ZOrdered(LazyFrameHandle rows, IReadOnlyList<ZOrderColumn> columns)
    {
        using DataTypeHandle binary = PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary);
        ExprHandle key = PolarsWrapper.MapMany(PolarsWrapper.Col(columns[0].Name), [.. columns.Skip(1).Select(static c => PolarsWrapper.Col(c.Name))], Keys, binary);
        return PolarsWrapper.LazyFrameSort(rows, [key], [false], [false], maintainOrder: false);

        // The engine's arrays are released as soon as the keys are made (else they wait for the collector).
        IArrowArray Keys(IReadOnlyList<IArrowArray> values)
        {
            try
            {
                return ZOrdering.Keys(values, columns);
            }
            finally
            {
                foreach (IArrowArray v in values) v.Dispose();
            }
        }
    }

    /// <summary>The value a sort field sorts by: its transform of its source column.</summary>
    internal static ExprHandle Key(SortField field, IcebergSchema schema, IReadOnlyDictionary<string, IcebergType> given)
    {
        List<string> path = Path(schema.Struct, field.SourceIds[0]) ?? throw new InvalidOperationException("A sort source is not a column reached through structs.");
        var source = (IcebergPrimitive)schema.FindField(field.SourceIds[0])!.Type;
        // A struct's field the rows' struct lacks is written null (as the sink reshapes the rows): so is its key.
        if (path.Count > 1 && GivenAt(given, path) is null) return PolarsWrapper.LitNull();
        ExprHandle value = PolarsWrapper.Col(path[0]);
        foreach (string name in path.Skip(1)) value = PolarsWrapper.StructFieldByName(value, [name]);
        Transform t = field.Transform;
        return (t.Kind, source.Kind) switch
        {
            // A uuid given as text sorts by its digits: lower case, they order as its bytes do.
            (TransformKind.Identity, PrimitiveKind.Uuid) when GivenAt(given, path) is IcebergPrimitive { Kind: PrimitiveKind.String } => PolarsWrapper.StrToLower(value),
            (TransformKind.Identity, _) => value,
            (TransformKind.Year, _) => PolarsWrapper.DtYear(value),
            (TransformKind.Month, _) => PolarsWrapper.Add(PolarsWrapper.Mul(Int32(PolarsWrapper.DtYear(PolarsWrapper.CloneExpr(value))), PolarsWrapper.Lit(12)),
                Int32(PolarsWrapper.DtMonth(value))),
            // A date is its day.
            (TransformKind.Day, PrimitiveKind.Date) => value,
            (TransformKind.Day, _) => PolarsWrapper.FloorDiv(PolarsWrapper.DtTimestamp(value, PlTimeUnit.Microseconds), PolarsWrapper.Lit(MicrosPerDay)),
            (TransformKind.Hour, _) => PolarsWrapper.FloorDiv(PolarsWrapper.DtTimestamp(value, PlTimeUnit.Microseconds), PolarsWrapper.Lit(MicrosPerHour)),
            (TransformKind.Truncate, PrimitiveKind.Int or PrimitiveKind.Long) => PolarsWrapper.FloorDiv(value, PolarsWrapper.Lit((long)t.Parameter)),
            // A decimal's truncation is of its unscaled value: the engine's physical value (an Int128).
            (TransformKind.Truncate, PrimitiveKind.Decimal) => PolarsWrapper.FloorDiv(PolarsWrapper.ExprToPhysical(value), PolarsWrapper.Lit((Int128)t.Parameter)),
            (TransformKind.Truncate, PrimitiveKind.String) => PolarsWrapper.StrHead(value, PolarsWrapper.Lit((long)t.Parameter)),
            (TransformKind.Truncate, PrimitiveKind.Binary) => PolarsWrapper.BinHead(value, PolarsWrapper.Lit((long)t.Parameter)),
            // Hashed in the table's type: a struct the engine could not shape comes with its leaves as given (a timestamp
            // in milliseconds, say), cast only when written. Uuids and fixed values go as given (bytes, or a uuid's text).
            (TransformKind.Bucket, PrimitiveKind.Uuid or PrimitiveKind.Fixed) => Bucketed(value, source, t.Parameter),
            (TransformKind.Bucket, _) => Bucketed(IcebergWriteColumns.CastTo(value, source, string.Join('.', path)), source, t.Parameter),
            _ => throw new InvalidOperationException($"The sort transform {t.Text} of a {source} column is not applied here."),
        };

        // A bucket (Iceberg's hash, no engine expression computes it): made from the batches the engine hands over.
        static ExprHandle Bucketed(ExprHandle value, IcebergPrimitive type, int buckets)
        {
            using DataTypeHandle int32 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int32);
            return PolarsWrapper.MapMany(value, [], Buckets, int32);

            // The engine's array is released as soon as the buckets are made (else it waits for the collector).
            IArrowArray Buckets(IReadOnlyList<IArrowArray> values)
            {
                try
                {
                    return IcebergBuckets.Of(values[0], type, buckets);
                }
                catch (IcebergException e)
                {
                    // Relayed through the engine: the caller sees this exception, not the engine's.
                    throw ManagedErrorRelay.Capture(e);
                }
                finally
                {
                    foreach (IArrowArray v in values) v.Dispose();
                }
            }
        }

        static ExprHandle Int32(ExprHandle e) => Cast(e, PolarsWrapper.NewPrimitiveType((int)PlDataType.Int32));

        static ExprHandle Cast(ExprHandle e, DataTypeHandle type)
        {
            using (type)
                return PolarsWrapper.ExprCast(e, PolarsWrapper.DataTypeExprFromDataType(type), strict: true, wrapNumerical: false);
        }
    }

    /// <summary>The names from the top level down to the field of id <paramref name="id"/> through structs; null when none.</summary>
    private static List<string>? Path(IcebergStruct s, int id)
    {
        foreach (IcebergField f in s.Fields)
        {
            if (f.Id == id) return [f.Name];
            if (f.Type is IcebergStruct inner && Path(inner, id) is { } rest) return [f.Name, .. rest];
        }
        return null;
    }

    /// <summary>The type of the rows' value at a path (the engine's, as an Iceberg type); null when the rows lack it.</summary>
    private static IcebergType? GivenAt(IReadOnlyDictionary<string, IcebergType> given, List<string> path)
    {
        if (!given.TryGetValue(path[0], out IcebergType? type)) return null;
        foreach (string name in path.Skip(1))
        {
            if (type is not IcebergStruct s || s.Fields.FirstOrDefault(f => f.Name == name) is not { } field) return null;
            type = field.Type;
        }
        return type;
    }
}
