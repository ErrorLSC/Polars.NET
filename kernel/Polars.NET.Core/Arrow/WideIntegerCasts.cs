using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Arrow;

/// <summary>
/// The engine's 128-bit integers for consumers of standard Arrow, which has no type for them (the engine exports its own
/// format, <c>_pli128</c>, which an ADBC driver refuses): as decimal(38, 0), nested ones too.
/// </summary>
internal static class WideIntegerCasts
{
    /// <summary>
    /// The frame with its 128-bit integer columns cast to decimal(38, 0), or null when it has none. The cast is strict:
    /// a value of 39 digits fails it, with the engine's error naming the column.
    /// </summary>
    public static DataFrameHandle? ToDecimals(DataFrameHandle frame)
    {
        List<ExprHandle> casts = [];
        using (SchemaHandle schema = PolarsWrapper.GetDataFrameSchema(frame))
        {
            ulong count = PolarsWrapper.GetSchemaLen(schema);
            for (ulong i = 0; i < count; i++)
            {
                PolarsWrapper.GetSchemaFieldAt(schema, i, out string name, out DataTypeHandle type);
                using (type)
                using (DataTypeHandle? target = Decimals(type))
                {
                    if (target is not null)
                        casts.Add(PolarsWrapper.ExprCast(PolarsWrapper.Col(name), PolarsWrapper.DataTypeExprFromDataType(target), strict: true, wrapNumerical: false));
                }
            }
        }
        return casts.Count == 0
            ? null
            : PolarsWrapper.LazyCollectEager(PolarsWrapper.LazyWithColumns(PolarsWrapper.DataFrameToLazy(frame), [.. casts]), optimize: false);
    }

    /// <summary><paramref name="type"/> with decimal(38, 0) for its 128-bit integers, or null when it has none.</summary>
    private static DataTypeHandle? Decimals(DataTypeHandle type)
    {
        switch (PolarsWrapper.GetDataTypeKind(type))
        {
            case PlDataType.Int128 or PlDataType.UInt128:
                return PolarsWrapper.NewDecimalType(38, 0);
            case PlDataType.List:
            {
                using DataTypeHandle inner = PolarsWrapper.GetInnerType(type);
                using DataTypeHandle? target = Decimals(inner);
                return target is null ? null : PolarsWrapper.NewListType(target);
            }
            case PlDataType.Array:
            {
                using DataTypeHandle inner = PolarsWrapper.GetInnerType(type);
                using DataTypeHandle? target = Decimals(inner);
                return target is null ? null : PolarsWrapper.NewArrayType(target, (uint)PolarsWrapper.DataTypeGetArrayWidth(type));
            }
            case PlDataType.Map:
            {
                using DataTypeHandle key = PolarsWrapper.GetMapKeyType(type), value = PolarsWrapper.GetMapValueType(type);
                using DataTypeHandle? keyTarget = Decimals(key), valueTarget = Decimals(value);
                return keyTarget is null && valueTarget is null ? null : PolarsWrapper.NewMapType(keyTarget ?? key, valueTarget ?? value);
            }
            case PlDataType.Struct:
                return Struct(type);
            default:
                return null;
        }
    }

    private static DataTypeHandle? Struct(DataTypeHandle type)
    {
        int count = (int)PolarsWrapper.GetStructLen(type);
        var names = new string[count];
        var fields = new DataTypeHandle[count];
        bool any = false;
        try
        {
            for (int i = 0; i < count; i++)
            {
                PolarsWrapper.GetStructField(type, (ulong)i, out names[i], out fields[i]);
                if (Decimals(fields[i]) is not { } target) continue;
                fields[i].Dispose();
                fields[i] = target;
                any = true;
            }
            return any ? PolarsWrapper.NewStructType(names, fields) : null;
        }
        finally
        {
            foreach (DataTypeHandle? field in fields) field?.Dispose();
        }
    }
}
