using System.Text.Json;
using Apache.Arrow;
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

    /// <summary>The values of <paramref name="exprs"/> (consumed) over <paramref name="df"/>, as the JSON object of one row.</summary>
    public static JsonDocument OneRow(DataFrameHandle df, ExprHandle[] exprs)
    {
        LazyFrameHandle lf = PolarsWrapper.LazySelect(PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(df)), exprs);
        using DataFrameHandle result = PolarsWrapper.LazyCollect(lf, PlEngine.Auto);
        using NativeBuffer buffer = Json.ManagedJson.WriteJsonNativeMemory(result, PlJsonFormat.JsonLines);
        return JsonDocument.Parse(buffer.Memory.ToArray()); // the document keeps its memory; the buffer does not outlive this call
    }

    /// <summary>
    /// The column <paramref name="name"/> of <paramref name="df"/> as one Arrow array, read in place (exported from the
    /// engine's memory, no managed copy) until it is disposed.
    /// </summary>
    public static IArrowArray ArrowColumn(DataFrameHandle df, string name)
    {
        using SeriesHandle column = PolarsWrapper.DataFrameGetColumn(df, name);
        using SeriesHandle chunked = PolarsWrapper.SeriesRechunk(column);
        return PolarsWrapper.SeriesToArrow(chunked);
    }

    /// <summary>Concatenates frames (taking them), in order unless <paramref name="maintainOrder"/> is false; null for none.</summary>
    public static LazyFrameHandle? Concat(List<LazyFrameHandle> frames, bool maintainOrder = true)
    {
        if (frames.Count == 0) return null;
        LazyFrameHandle all = frames.Count == 1
            ? frames[0]
            : PolarsWrapper.LazyConcat([.. frames], PlConcatType.Vertical, rechunk: false, parallel: true, toSupertypes: false, maintainOrder: maintainOrder);
        frames.Clear();
        return all;
    }
}
