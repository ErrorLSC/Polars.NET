using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;

namespace Polars.NET.Core.Helpers;

/// <summary>.NET date and time formats as the engine's (strftime, Rust's chrono).</summary>
public static partial class DateTimeFormatHelper
{
    /// <summary>
    /// The strftime pattern of a .NET date and time format, custom (<c>M/d/yyyy h:mm tt</c>, with <c>YYYY</c>, <c>YY</c> and
    /// <c>DD</c> as aliases) or standard (<c>g</c>), in the invariant culture. A format that holds a <c>%</c> is a strftime
    /// pattern already, and the engine's own names (<c>iso</c>, <c>iso:strict</c>, <c>polars</c>) stay as they are.
    /// </summary>
    /// <exception cref="FormatException">The format has a part the engine cannot write or read.</exception>
    public static string? ToChronoFormat(string? format) => format switch
    {
        null => null,
        "" or "iso" or "iso:strict" or "polars" => format,
        "o" or "O" or "s" => "%Y-%m-%dT%H:%M:%S",
        "d" => "%m/%d/%Y",
        "D" => "%A, %B %d, %Y",
        "t" => "%H:%M",
        "T" => "%H:%M:%S",
        "f" => "%A, %d %B %Y %H:%M",
        "F" => "%A, %d %B %Y %H:%M:%S",
        "g" => "%m/%d/%Y %H:%M",
        "G" => "%m/%d/%Y %H:%M:%S",
        "m" or "M" => "%B %d",
        "y" or "Y" => "%Y %B",
        "r" or "R" => "%a, %d %b %Y %H:%M:%S GMT",
        "u" => "%Y-%m-%d %H:%M:%SZ",
        _ when format.Contains('%') => InStrftime(format),
        // Alone, a letter is a standard format, or none.
        [char letter] when char.IsAsciiLetter(letter) => throw Unsupported(format, format),
        _ => TryTranslate(format, CultureInfo.InvariantCulture.DateTimeFormat, engineForms: true, out string? unsupported) ?? throw Unsupported(format, unsupported!),
    };

    private static FormatException Unsupported(string format, string part) =>
        new($"The date and time format \"{format}\" has a part the engine does not have: {part}. "
            + "Write text that is no part of the date in quotes (\"'day' d\"), or give a strftime pattern (\"%Y-%m-%d %H:%M:%S%.3f\").");

    /// <summary>
    /// A .NET custom format as a strftime pattern, or null, with the part that has none in <paramref name="unsupported"/>.
    /// With <paramref name="engineForms"/> also what the engine has and .NET has not, or not alike: the aliases YYYY, YY and
    /// DD, <c>zzz</c> (the offset of a column with a time zone) and <c>.FFF</c> (the fraction there is, in threes of digits).
    /// </summary>
    internal static string? TryTranslate(string format, DateTimeFormatInfo culture, bool engineForms, out string? unsupported)
    {
        var english = CultureInfo.InvariantCulture.DateTimeFormat;
        bool englishMonths = culture.MonthNames.SequenceEqual(english.MonthNames) && culture.AbbreviatedMonthNames.SequenceEqual(english.AbbreviatedMonthNames);
        bool englishDays = culture.DayNames.SequenceEqual(english.DayNames) && culture.AbbreviatedDayNames.SequenceEqual(english.AbbreviatedDayNames);
        bool englishAmPm = culture is { AMDesignator: "AM", PMDesignator: "PM" };
        var output = new StringBuilder();
        unsupported = null;
        int i = 0;
        while (i < format.Length)
        {
            char c = format[i];
            int run = 1;
            while (i + run < format.Length && format[i + run] == c) run++;
            string? specifier = (c, run) switch
            {
                ('y', 2) => "%y",
                ('y', 4) => "%Y",
                ('M', 1) => "%-m",
                ('M', 2) => "%m",
                ('M', 3) when englishMonths => "%b",
                ('M', 4) when englishMonths => "%B",
                ('d', 1) => "%-d",
                ('d', 2) => "%d",
                ('d', 3) when englishDays => "%a",
                ('d', 4) when englishDays => "%A",
                ('H', 1) => "%-H",
                ('H', 2) => "%H",
                ('h', 1) => "%-I",
                ('h', 2) => "%I",
                ('m', 1) => "%-M",
                ('m', 2) => "%M",
                ('s', 1) => "%-S",
                ('s', 2) => "%S",
                ('t', 2) when englishAmPm => "%p",
                ('f', 3) => "%3f",
                ('f', 6) => "%6f",
                ('Y', 2) when engineForms => "%y",
                ('Y', 4) when engineForms => "%Y",
                ('D', 2) when engineForms => "%d",
                ('z', 3) when engineForms => "%:z",
                _ => null,
            };
            if (specifier is not null)
            {
                output.Append(specifier);
                i += run;
                continue;
            }
            switch (c)
            {
                // chrono's %.f reads nothing when no dot follows.
                case '.' when engineForms && run == 1 && FractionLength(format, i + 1) is > 0 and <= 7 and var digits:
                    output.Append("%.f");
                    i += 1 + digits;
                    break;
                case 'y' or 'M' or 'd' or 'H' or 'h' or 'm' or 's' or 't' or 'f' or 'F' or 'g' or 'z' or 'K':
                    unsupported = new string(c, run);
                    return null;
                case '/':
                    Literal(string.Concat(Enumerable.Repeat(culture.DateSeparator, run)));
                    i += run;
                    break;
                case ':':
                    Literal(string.Concat(Enumerable.Repeat(culture.TimeSeparator, run)));
                    i += run;
                    break;
                case '\'' or '"':
                    int close = format.IndexOf(c, i + 1);
                    if (close == -1)
                    {
                        unsupported = "a quote that is not closed";
                        return null;
                    }
                    Literal(format[(i + 1)..close]);
                    i = close + 1;
                    break;
                // "%d" is the one-letter custom format "d".
                case '%' when run == 1 && i + 1 < format.Length:
                    i++;
                    break;
                case '%':
                    unsupported = "%";
                    return null;
                case '\\' when i + 1 < format.Length:
                    Literal(format[i + 1].ToString());
                    i += 2;
                    break;
                default:
                    Literal(new string(c, run));
                    i += run;
                    break;
            }
        }
        return output.ToString();

        void Literal(string text) => output.Append(text.Replace("%", "%%"));

        static int FractionLength(string format, int from)
        {
            int end = from;
            while (end < format.Length && format[end] == 'F') end++;
            return end - from;
        }
    }

    /// <summary>A strftime pattern, the .NET parts of two letters or more beside its own translated (<c>%Y/MM</c>), as ever.</summary>
    private static string InStrftime(string format) =>
        NetPartRegex().Replace(format, part => part.Value switch
        {
            "yyyy" or "YYYY" => "%Y",
            "yy" or "YY" => "%y",
            "MMMM" => "%B",
            "MMM" => "%b",
            "MM" => "%m",
            "dddd" => "%A",
            "ddd" => "%a",
            "dd" or "DD" => "%d",
            "HH" => "%H",
            "hh" => "%I",
            "mm" => "%M",
            "ss" => "%S",
            "ffffff" => "%6f",
            "fff" => "%3f",
            _ => "%.f",
        });

    [GeneratedRegex(@"yyyy|YYYY|yy|YY|MMMM|MMM|MM|dddd|ddd|dd|DD|HH|hh|mm|ss|ffffff|fff|\.F{1,7}")]
    private static partial Regex NetPartRegex();
}
