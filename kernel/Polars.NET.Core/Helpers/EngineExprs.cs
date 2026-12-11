using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Helpers;

/// <summary>Small engine expressions and queries the lakehouse operations share.</summary>
internal static class EngineExprs
{
    /// <summary><paramref name="expr"/> (consumed) cast to Int64, strictly.</summary>
    public static ExprHandle Int64(ExprHandle expr)
    {
        using DataTypeHandle int64 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64);
        return PolarsWrapper.ExprCast(expr, PolarsWrapper.DataTypeExprFromDataType(int64), strict: true, wrapNumerical: false);
    }

    /// <summary>A null of type Int64.</summary>
    public static ExprHandle NullInt64() => Int64(PolarsWrapper.LitNull());

    /// <summary>The number of rows of <paramref name="rows"/> (consumed), counted by the engine.</summary>
    public static long Count(LazyFrameHandle rows, PlEngine engine = PlEngine.Auto)
    {
        using DataFrameHandle df = PolarsWrapper.LazyCollect(PolarsWrapper.LazySelect(rows, [PolarsWrapper.Alias(Int64(PolarsWrapper.Len()), "n")]), engine);
        using SeriesHandle n = PolarsWrapper.DataFrameGetColumn(df, "n");
        return PolarsWrapper.SeriesGetInt64Fast(n, 0);
    }
}
