using System.Text.RegularExpressions;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Linq.Execution;

/// <summary>
/// The engine's failures that a LINQ query reports as .NET reports the same condition. The engine's other errors stay
/// <see cref="PolarsException"/>s, as they are outside a query.
/// </summary>
internal static partial class EngineErrors
{
    /// <summary>Collects the plan, its failures reported as .NET's (<see cref="AsDotNet"/>).</summary>
    public static DataFrameHandle Collect(LazyFrameHandle plan)
    {
        try
        {
            return PolarsWrapper.LazyCollect(plan, PlEngine.Auto);
        }
        catch (PolarsException e) when (AsDotNet(e) is { } translated)
        {
            throw translated;
        }
    }

    /// <summary>
    /// The .NET exception for an engine failure, if it has one. A decimal sum, difference or product outside the
    /// query's decimals (Decimal(38, 18): twenty integer digits and eighteen places, where System.Decimal holds up to
    /// 7.9e28), also the sum of a column's (Sum, Average), is an <see cref="OverflowException"/> naming the limit and the
    /// way around it; so is a count past int.MaxValue.
    /// </summary>
    public static Exception? AsDotNet(PolarsException e)
    {
        if (DecimalOverflow().Match(e.Message) is { Success: true } m)
        {
            return new OverflowException(
                $"A decimal {m.Groups[1].Value} gives a value the query's decimals cannot hold: Decimal({m.Groups[2].Value}, {m.Groups[3].Value}) keeps "
                + $"{int.Parse(m.Groups[2].Value) - int.Parse(m.Groups[3].Value)} integer digits and {m.Groups[3].Value} places, where System.Decimal "
                + "holds up to 7.9e28. Compute it as a double (`(double)a * b`), or scale the operands down first.",
                e);
        }
        if (e.Message.Contains("overflow in decimal addition in sum", StringComparison.Ordinal))
        {
            return new OverflowException(
                "A decimal sum (or the sum an Average divides) gives a value the query's decimals cannot hold: a decimal keeps 38 "
                + "digits, its places among them (a frame's 18, leaving twenty integer digits), where System.Decimal holds up to "
                + "7.9e28. Sum them as doubles (`Sum(x => (double)x.Price)`), or scale the values down first.",
                e);
        }
        // A count is cast to the int Count returns, strictly (the only strict cast to Int32 a query makes): it fails past
        // int.MaxValue rows.
        if (CountOverflow().Match(e.Message) is { Success: true } c)
        {
            return new OverflowException(
                $"A count of {c.Groups[1].Value} is past int.MaxValue, the most Count() returns. Count with LongCount() instead.",
                e);
        }
        return null;
    }

    [GeneratedRegex(@"overflow in decimal (addition|subtraction|multiplication|division): result doesn't fit Decimal\((\d+), (\d+)\)")]
    private static partial Regex DecimalOverflow();

    [GeneratedRegex(@"conversion from `(?:u32|i64)` to `i32` failed in column '[^']*' for \d+ out of \d+ values: \[(\d+)")]
    private static partial Regex CountOverflow();
}
