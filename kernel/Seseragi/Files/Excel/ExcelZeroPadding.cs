using System.Globalization;
using System.Numerics;

namespace Kaminari.Seseragi.Files.Excel;

/// <summary>
/// A number format that shows whole numbers with leading zeros, as codes are kept in a sheet: two or more <c>0</c>, single
/// hyphens between them allowed (<c>0000</c>, <c>000-0000</c>), nothing else shown. Sections with conditions choose by the
/// value, as Excel's Japanese postal code does (<c>[&lt;=999]000;[&lt;=9999]000-00;000-0000</c>). A section shows its
/// numbers by a layout: a bit per character from the last (lowest) to the first, 1 for a digit and 0 for a hyphen; the
/// layout 0 is that of a section that shows them any other way.
/// </summary>
internal sealed class ExcelZeroPadding
{
    /// <summary>When a section applies.</summary>
    public enum Comparison : byte
    {
        Always,
        Less,
        LessOrEqual,
        Equal,
        NotEqual,
        GreaterOrEqual,
        Greater,
    }

    /// <summary>A section: the values it shows (compared with <paramref name="Limit"/>) and its layout.</summary>
    public readonly record struct Section(Comparison When, double Limit, uint Layout)
    {
        public bool Shows(double value) => When switch
        {
            Comparison.Less => value < Limit,
            Comparison.LessOrEqual => value <= Limit,
            Comparison.Equal => value == Limit,
            Comparison.NotEqual => value != Limit,
            Comparison.GreaterOrEqual => value >= Limit,
            Comparison.Greater => value > Limit,
            _ => true,
        };
    }

    private const int MaxCharacters = 32; // a layout's bits

    private readonly Section[] _sections;

    private ExcelZeroPadding(Section[] sections) => _sections = sections;

    /// <summary>The padding of the sections in the order they are asked; null when none pads.</summary>
    public static ExcelZeroPadding? Of(Section[] sections) => sections.Any(s => s.Layout != 0) ? new(sections) : null;

    /// <summary>The padding of a format code; null when it does not pad.</summary>
    public static ExcelZeroPadding? Parse(ReadOnlySpan<char> code)
    {
        List<Section> sections = [];
        do
        {
            Section section = ParseSection(ref code);
            sections.Add(section);
            // Without a condition the sections are those of positive numbers, negative ones, zero and text: the first counts.
            if (section.When == Comparison.Always) break;
        } while (!code.IsEmpty);
        return Of([.. sections]);
    }

    /// <summary>The layout <paramref name="value"/> is shown by; 0 for one shown another way, or not whole.</summary>
    public uint LayoutOf(double value)
    {
        if (value != Math.Floor(value) || Math.Abs(value) >= 1e15) return 0;
        foreach (Section section in _sections)
            if (section.Shows(value)) return section.Layout;
        return 0;
    }

    /// <summary>A whole number (below 10^15) as its layout shows it, a negative one with its sign.</summary>
    public static bool TryFormat(double value, uint layout, Span<byte> destination, out int written)
    {
        Span<byte> buffer = stackalloc byte[MaxCharacters + 16];
        int start = buffer.Length;
        ulong left = (ulong)Math.Abs(value);
        for (; layout != 0 || left != 0; layout >>= 1)
        {
            if (layout != 0 && (layout & 1) == 0)
            {
                buffer[--start] = (byte)'-';
                continue;
            }
            (left, ulong digit) = Math.DivRem(left, 10);
            buffer[--start] = (byte)('0' + digit);
        }
        if (value < 0) buffer[--start] = (byte)'-';
        written = buffer.Length - start;
        return buffer[start..].TryCopyTo(destination);
    }

    /// <summary>A layout with a digit more at its end.</summary>
    private static ulong Digit(ulong layout) => layout << 1 | 1;

    /// <summary>The layout of <paramref name="digits"/> digits with hyphens before the last n of them, for each n in <paramref name="hyphens"/>; 0 when it is none.</summary>
    public static uint Layout(int digits, ReadOnlySpan<int> hyphens)
    {
        if (digits is < 2 or > MaxCharacters) return 0;
        ulong layout = 0;
        for (int left = digits; left > 0; left--)
        {
            if (hyphens.Contains(left))
            {
                if (left == digits) return 0; // before the first digit
                layout <<= 1;
            }
            layout = Digit(layout);
        }
        return Checked(layout);
    }

    // Two digits at least, a digit at both ends, and no more characters than bits.
    private static uint Checked(ulong layout) =>
        (layout & 1) != 0 && layout <= uint.MaxValue && BitOperations.PopCount(layout) >= 2 ? (uint)layout : 0;

    // One section, taken off the code with the ';' after it.
    private static Section ParseSection(ref ReadOnlySpan<char> code)
    {
        Comparison when = Comparison.Always;
        double limit = 0;
        ulong layout = 0;
        bool other = false; // something else is shown
        int i = 0;
        for (; i < code.Length && code[i] != ';'; i++)
        {
            switch (code[i])
            {
                case '0':
                    layout = Digit(layout);
                    break;
                case '-':
                    Hyphen();
                    break;
                case '\\':
                    if (++i < code.Length && code[i] == '-') Hyphen();
                    else other = true;
                    break;
                case '"':
                    int close = code[(i + 1)..].IndexOf('"');
                    ReadOnlySpan<char> quoted = close < 0 ? code[(i + 1)..] : code.Slice(i + 1, close);
                    if (quoted is "-") Hyphen();
                    else other |= !quoted.IsEmpty;
                    i += quoted.Length + 1;
                    break;
                case '_' or '*':
                    i++; // a character's width, a fill
                    break;
                case '[':
                    int end = code[(i + 1)..].IndexOf(']');
                    ReadOnlySpan<char> inside = end < 0 ? code[(i + 1)..] : code.Slice(i + 1, end);
                    if (inside is ['<' or '>' or '=', ..]) other |= !TryCondition(inside, out when, out limit);
                    // A currency's symbol, and digits of another script; else a colour or a locale, which show nothing.
                    else other |= inside is ['$', not '-', ..] || inside.Contains("Num", StringComparison.OrdinalIgnoreCase);
                    i += inside.Length + 1;
                    break;
                default:
                    other = true;
                    break;
            }
            other |= layout > uint.MaxValue;
            if (other) layout = 0;
        }
        code = i < code.Length ? code[(i + 1)..] : [];
        return new(when, limit, other ? 0 : Checked(layout));

        void Hyphen()
        {
            if ((layout & 1) == 0) other = true; // before the first digit, or after another hyphen
            layout <<= 1;
        }
    }

    /// <summary>A comparison and its number: <c>&lt;=999</c>, <c>&lt;&gt;0</c> (<c>!=0</c> in OpenDocument).</summary>
    public static bool TryCondition(ReadOnlySpan<char> text, out Comparison when, out double limit)
    {
        (when, int length) = text switch
        {
            ['<', '=', ..] => (Comparison.LessOrEqual, 2),
            ['<', '>', ..] or ['!', '=', ..] => (Comparison.NotEqual, 2),
            ['>', '=', ..] => (Comparison.GreaterOrEqual, 2),
            ['<', ..] => (Comparison.Less, 1),
            ['>', ..] => (Comparison.Greater, 1),
            ['=', ..] => (Comparison.Equal, 1),
            _ => (Comparison.Always, 0),
        };
        return double.TryParse(text[length..], NumberStyles.Float, CultureInfo.InvariantCulture, out limit) && length > 0;
    }
}
