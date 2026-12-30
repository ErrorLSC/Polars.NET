using System.Text;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Text;

namespace Kaminari.Inazuma.Binding;

/// <summary>The formats of numbers a plan names, as the kernel takes them.</summary>
internal static class NumberFormats
{
    public static TextAlign AlignOf(ValueFormat format) =>
        format.Alignment.IsStart ? TextAlign.Start : format.Alignment.IsEnd ? TextAlign.End : format.Alignment.IsCenter ? TextAlign.Center : TextAlign.Inside;

    public static NumberFormat Of(ValueFormat format) => new()
    {
        Notation = format.Notation.IsFixed ? NumberNotation.Fixed
            : format.Notation.IsScientific ? NumberNotation.Scientific
            : format.Notation.IsGeneral ? NumberNotation.General
            : format.Notation.IsHexadecimal ? NumberNotation.Hexadecimal
            : NumberNotation.Plain,
        Upper = format.Upper,
        Precision = format.Precision?.Value ?? 0,
        PositivePrefix = Bytes(format.Plus),
        Separator = Bytes(format.Separator),
        Width = format.Width,
        Align = AlignOf(format),
        Fill = Bytes(format.Fill),
    };

    /// <summary>.NET's format F, or N where digits are grouped, with the signs of a culture.</summary>
    public static NumberFormat Of(ScalarFunction.FixedText format)
    {
        NumberTextSymbols symbols = format.symbols;
        NumberGrouping? grouping = format.grouping?.Value;
        // (NumberFormatInfo.NumberNegativePattern.)
        var (before, behind) = grouping?.NegativePattern switch
        {
            0 => ("(", ")"),
            2 => (symbols.NegativeSign + " ", ""),
            3 => ("", symbols.NegativeSign),
            4 => ("", " " + symbols.NegativeSign),
            _ => (symbols.NegativeSign, ""),
        };
        return new()
        {
            Notation = NumberNotation.Fixed,
            Precision = format.digits,
            NegativePrefix = Bytes(before),
            NegativeSuffix = Bytes(behind),
            Point = Bytes(symbols.DecimalSeparator),
            Separator = Bytes(grouping?.Separator ?? ""),
            GroupSizes = grouping is null ? [] : [.. grouping.Sizes],
            NaN = Bytes(symbols.NaN),
            PositiveInfinity = Bytes(symbols.PositiveInfinity),
            NegativeInfinity = Bytes(symbols.NegativeInfinity),
        };
    }

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);
}
