using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Linq.Backend;

/// <summary>Uniform contract to expose the compiled native LazyFrameHandle of a Polars queryable without leaking generic parameters.</summary>
internal interface IPolarsPlanSource
{
    /// <summary>Compiles the queryable pipeline stages and returns the final optimized LazyFrameHandle.</summary>
    LazyFrameHandle GetCompiledLazyFrameHandle();
}

internal static class NativeOpsApplier
{
    /// <summary>All column names of a LazyFrame's schema with their DataTypeHandle.</summary>
    public static (string Name, DataTypeHandle Type)[] GetLazySchemaFields(LazyFrameHandle lf)
    {
        var schema = PolarsWrapper.GetLazySchema(lf);
        var count = PolarsWrapper.GetSchemaLen(schema);
        var fields = new (string, DataTypeHandle)[(int)count];
        for (int i = 0; i < fields.Length; i++)
        {
            PolarsWrapper.GetSchemaFieldAt(schema, (ulong)i, out string name, out DataTypeHandle type);
            fields[i] = (name, type);
        }
        return fields;
    }

    /// <summary>
    /// Both sides of a union over the same columns: those of <paramref name="left"/>, which the right side's match by name
    /// where the names are the same, else by position. A column of two number types becomes one that holds the values of
    /// both; any other of two types becomes the left side's.
    /// </summary>
    public static (LazyFrameHandle Left, LazyFrameHandle Right) AlignSides(
        (string Name, DataTypeHandle Type)[] leftFields,
        (string Name, DataTypeHandle Type)[] rightFields,
        LazyFrameHandle left,
        LazyFrameHandle right)
    {
        if (leftFields.Length != rightFields.Length) return (left, right);
        bool byName = leftFields.Select(static f => f.Name).ToHashSet().SetEquals(rightFields.Select(static f => f.Name));
        var typesByName = byName ? rightFields.ToDictionary(static f => f.Name, static f => f.Type) : null;
        var leftColumns = new ExprHandle[leftFields.Length];
        var rightColumns = new ExprHandle[leftFields.Length];
        bool widensLeft = false;
        for (int i = 0; i < leftFields.Length; i++)
        {
            var (name, leftType) = leftFields[i];
            var (rightName, rightType) = byName ? (name, typesByName![name]) : rightFields[i];
            var both = PolarsWrapper.DataTypeEq(leftType, rightType)
                ? leftType
                : CommonType(PolarsWrapper.GetDataTypeKind(leftType), PolarsWrapper.GetDataTypeKind(rightType)) switch
                {
                    PlDataType.Null => rightType,
                    { } wider => PolarsWrapper.NewPrimitiveType((int)wider),
                    null => leftType,
                };
            widensLeft |= !PolarsWrapper.DataTypeEq(both, leftType);
            leftColumns[i] = As(PolarsWrapper.Col(name), leftType, both);
            var aligned = As(PolarsWrapper.Col(rightName), rightType, both);
            rightColumns[i] = byName ? aligned : PolarsWrapper.Alias(aligned, name);
        }
        return (widensLeft ? PolarsWrapper.LazySelect(left, leftColumns) : left, PolarsWrapper.LazySelect(right, rightColumns));

        static ExprHandle As(ExprHandle column, DataTypeHandle from, DataTypeHandle to) =>
            PolarsWrapper.DataTypeEq(from, to)
                ? column
                : PolarsWrapper.ExprCast(column, PolarsWrapper.DataTypeExprFromDataType(to), strict: false, wrapNumerical: false);
    }

    /// <summary>
    /// The type that holds the values of both number types, Null where the left side has no values at all (the right side's
    /// type then), or null where the left side's type is kept. Of UInt64 and a signed type that is the left side's too: no
    /// integer type holds both.
    /// </summary>
    private static PlDataType? CommonType(PlDataType left, PlDataType right) => (left, right) switch
    {
        (PlDataType.Null, _) => PlDataType.Null,
        _ when !IsNumber(left) || !IsNumber(right) => null,
        _ when IsFloat(left) || IsFloat(right) => left == PlDataType.Float32 && right == PlDataType.Float32 ? null : PlDataType.Float64,
        (PlDataType.UInt64, _) or (_, PlDataType.UInt64) => IsUnsigned(left) && IsUnsigned(right) ? PlDataType.UInt64 : null,
        _ => PlDataType.Int64,
    };

    private static bool IsFloat(PlDataType t) => t is PlDataType.Float32 or PlDataType.Float64;

    private static bool IsUnsigned(PlDataType t) => t is PlDataType.UInt8 or PlDataType.UInt16 or PlDataType.UInt32 or PlDataType.UInt64;

    private static bool IsNumber(PlDataType t) => IsFloat(t) || IsUnsigned(t) || t is PlDataType.Int8 or PlDataType.Int16 or PlDataType.Int32 or PlDataType.Int64;
}
