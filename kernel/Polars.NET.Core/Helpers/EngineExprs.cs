using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Json;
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

    /// <summary>
    /// The values of <paramref name="exprs"/> (consumed) over <paramref name="df"/>, as one row read by position: the
    /// value of <c>exprs[i]</c> is the row's value <c>i</c>, in the engine's JSON form.
    /// </summary>
    public static EngineRow OneRow(DataFrameHandle df, ExprHandle[] exprs)
    {
        int count = exprs.Length;
        LazyFrameHandle lf = PolarsWrapper.LazySelect(PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(df)), exprs);
        using DataFrameHandle result = PolarsWrapper.LazyCollect(lf, PlEngine.Auto);
        return new EngineRow(Json.ManagedJson.WriteJsonNativeMemory(result, PlJsonFormat.JsonLines), count);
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

/// <summary>
/// One row of values the engine computed (<see cref="EngineExprs.OneRow"/>), read by position from its JSON (held in
/// native memory until disposed): null, numbers, strings and booleans as the engine writes them.
/// </summary>
internal sealed class EngineRow : IDisposable
{
    private readonly NativeBuffer _json;
    private readonly JsonSlot[] _values;

    /// <param name="json">The row as one line of JSON (taken).</param>
    /// <param name="count">The number of values the row must have.</param>
    /// <exception cref="InvalidOperationException">The row has another number of values.</exception>
    public EngineRow(NativeBuffer json, int count)
    {
        _json = json;
        try
        {
            ReadOnlySpan<byte> text = json.Memory.Span;
            _values = JsonFields.Values(text, JsonFields.Root(text), "The engine's row");
            if (_values.Length != count)
                throw new InvalidOperationException($"The engine gave {_values.Length} values for {count} expressions.");
        }
        catch
        {
            ((IDisposable)json).Dispose();
            throw;
        }
    }

    private ReadOnlySpan<byte> Text => _json.Memory.Span;

    /// <summary>Whether value <paramref name="i"/> is null.</summary>
    public bool IsNull(int i) => !_values[i].HasValue;

    /// <summary>Whether value <paramref name="i"/> is <c>true</c>.</summary>
    public bool IsTrue(int i) => _values[i].Type == JsonTokenType.True;

    /// <summary>Whether value <paramref name="i"/> is a string.</summary>
    public bool IsString(int i) => _values[i].Type == JsonTokenType.String;

    /// <summary>Whether value <paramref name="i"/> is a number.</summary>
    public bool IsNumber(int i) => _values[i].Type == JsonTokenType.Number;

    /// <summary>A string value; null for null.</summary>
    /// <exception cref="FormatException">It is not a string.</exception>
    public string? String(int i) => JsonFields.String(Text, _values[i], $"Value {i}");

    /// <summary>A whole number.</summary>
    /// <exception cref="FormatException">It is null or not an integer of 64 bits.</exception>
    public long Int64(int i) => JsonFields.Int64(Text, _values[i], $"Value {i}") ?? throw Null(i);

    /// <summary>A whole number of 32 bits.</summary>
    /// <exception cref="FormatException">It is null or not an integer of 32 bits.</exception>
    public int Int32(int i) => JsonFields.Int32(Text, _values[i], $"Value {i}") ?? throw Null(i);

    /// <summary>A number as the nearest double.</summary>
    /// <exception cref="FormatException">It is null or not a number.</exception>
    public double Double(int i) => JsonFields.Double(Text, _values[i], $"Value {i}") ?? throw Null(i);

    /// <summary>A number as the nearest float (read from its text).</summary>
    /// <exception cref="FormatException">It is null or not a number.</exception>
    public float Single(int i) => JsonFields.Single(Text, _values[i], $"Value {i}") ?? throw Null(i);

    /// <summary>A boolean.</summary>
    /// <exception cref="FormatException">It is null or not true or false.</exception>
    public bool Boolean(int i) => JsonFields.Boolean(_values[i], $"Value {i}") ?? throw Null(i);

    /// <summary>A value's JSON text as written (a string with its quotes).</summary>
    public string Json(int i) => Encoding.UTF8.GetString(JsonFields.Text(Text, _values[i]));

    /// <summary>A value shown as text: a string as itself, null as empty, true and false as <c>True</c> and <c>False</c>, others as their JSON.</summary>
    public string Shown(int i) => _values[i].Type switch
    {
        JsonTokenType.String => String(i)!,
        JsonTokenType.Null => "",
        JsonTokenType.True => bool.TrueString,
        JsonTokenType.False => bool.FalseString,
        _ => Json(i),
    };

    public void Dispose() => ((IDisposable)_json).Dispose();

    private static FormatException Null(int i) => new($"Value {i} is null.");
}
