using System.Globalization;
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

    /// <summary>.NET's format P of a decimal that is the percentage already.</summary>
    public static NumberFormat Of(ScalarFunction.PercentText format)
    {
        // (NumberFormatInfo.PercentPositivePattern and PercentNegativePattern: n the digits, % the symbol.)
        string positive = format.layout.PositivePattern switch { 0 => "n %", 1 => "n%", 2 => "%n", _ => "% n" };
        string negative = format.layout.NegativePattern switch
        {
            0 => "-n %", 1 => "-n%", 2 => "-%n", 3 => "%-n", 4 => "%n-", 5 => "n-%", 6 => "n%-", 7 => "-% n", 8 => "n %-", 9 => "% n-", 10 => "% -n", _ => "n- %",
        };
        return new()
        {
            Notation = NumberNotation.Fixed,
            Precision = format.digits,
            PositivePrefix = Around(positive, 0),
            PositiveSuffix = Around(positive, 1),
            NegativePrefix = Around(negative, 0),
            NegativeSuffix = Around(negative, 1),
            Point = Bytes(format.symbols.DecimalSeparator),
            Separator = Bytes(format.layout.GroupSeparator),
            GroupSizes = [.. format.layout.Sizes],
        };

        byte[] Around(string pattern, int side) => Bytes(string.Concat(pattern.Split('n')[side].Select(c => c switch { '-' => format.symbols.NegativeSign, '%' => format.layout.Symbol, _ => " " })));
    }

    /// <summary>What .NET's own ToString writes a number by in place of a function of the plan; null for a function that is none such.</summary>
    public static DotNetNumberFormat? DotNetOf(ScalarFunction function) => function switch
    {
        ScalarFunction.FloatToText shown => new("", Symbols(shown.symbols)),
        ScalarFunction.FloatScientific shown => new(shown.precision == 0 && shown.letter is 'G' or 'g' ? $"{shown.letter}" : $"{shown.letter}{shown.precision}", Symbols(shown.symbols), shown.precision),
        ScalarFunction.PercentText shown => new($"P{shown.digits}", Percents(shown), shown.digits, writesAllDigits: true, mostScale: 2),
        ScalarFunction.CustomNumberText shown => Custom(shown),
        _ => null,
    };

    private static NumberFormatInfo Symbols(NumberTextSymbols symbols) => new()
    {
        NegativeSign = symbols.NegativeSign,
        PositiveSign = symbols.PositiveSign,
        NumberDecimalSeparator = symbols.DecimalSeparator,
        NaNSymbol = symbols.NaN,
        PositiveInfinitySymbol = symbols.PositiveInfinity,
        NegativeInfinitySymbol = symbols.NegativeInfinity,
    };

    private static NumberFormatInfo Percents(ScalarFunction.PercentText format)
    {
        NumberFormatInfo symbols = Symbols(format.symbols);
        symbols.PercentSymbol = format.layout.Symbol;
        symbols.PercentDecimalSeparator = format.symbols.DecimalSeparator;
        symbols.PercentGroupSeparator = format.layout.GroupSeparator;
        symbols.PercentGroupSizes = [.. format.layout.Sizes];
        symbols.PercentPositivePattern = format.layout.PositivePattern;
        symbols.PercentNegativePattern = format.layout.NegativePattern;
        return symbols;
    }

    // A custom format written out again from what the plan read of it: the same number in the same places.
    private static DotNetNumberFormat Custom(ScalarFunction.CustomNumberText format)
    {
        NumberFormatInfo symbols = Symbols(format.symbols);
        symbols.NumberGroupSeparator = format.grouping.Separator;
        symbols.NumberGroupSizes = [.. format.grouping.Sizes];
        // (The symbols are in the text of the sections: what is left of % and ‰ is that they scale.)
        symbols.PercentSymbol = symbols.PerMilleSymbol = "";
        NumberSection?[] sections = format.pattern.Zero is null && format.pattern.Negative is null ? [format.pattern.Positive] : [format.pattern.Positive, format.pattern.Negative?.Value, format.pattern.Zero?.Value];
        return new(string.Join(';', sections.Select(static s => s is null ? "" : Section(s))), symbols, writesAllDigits: true, mostScale: sections.Max(static s => s?.Scale ?? 0));

        static string Section(NumberSection section)
        {
            int scale = section.Scale;
            string scaled = "";
            for (; scale % 3 != 0; scale -= 2) scaled += "%";
            string digits = "";
            if (section.HasDigits)
            {
                string whole = section.MinInteger == 0 ? "#" : new('0', section.MinInteger);
                digits = (section.Grouped ? "#," : "") + whole + new string(',', Math.Max(0, -scale / 3));
                if (section.MaxFraction > 0) digits += "." + new string('0', section.MinFraction) + new string('#', section.MaxFraction - section.MinFraction);
            }
            return Plain(section.Prefix) + digits + Plain(section.Suffix) + scaled + new string('‰', Math.Max(0, scale / 3));
        }

        static string Plain(string text) => string.Concat(text.Select(static c => $"\\{c}"));
    }

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);
}
