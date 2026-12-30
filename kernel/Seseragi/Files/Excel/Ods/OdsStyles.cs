using Kaminari.Sazanami.Text.Xml;
using Kaminari.Seseragi.Files.Excel.Xml;

namespace Kaminari.Seseragi.Files.Excel.Ods;

/// <summary>
/// What the reader needs from an OpenDocument spreadsheet's styles and settings: which table styles hide a sheet
/// (<c>table:display="false"</c> in <c>style:table-properties</c>), which cell styles format time values as elapsed
/// time (their data style, found through <c>style:parent-style-name</c>, is a <c>number:time-style</c> with
/// <c>number:truncate-on-overflow="false"</c>, as <c>[HH]:MM:SS</c> is) or whole numbers with leading zeros (a
/// <c>number:number-style</c> of digits alone, two at least, with hyphens between them), and the null date
/// (<c>table:null-date</c>). Fed token by token from content.xml and styles.xml (or a flat document).
/// </summary>
internal sealed class OdsStyles
{
    private readonly HashSet<string> _hiddenTables = new(StringComparer.Ordinal);
    private readonly Dictionary<string, (string? DataStyle, string? Parent)> _cellStyles = new(StringComparer.Ordinal);
    private readonly HashSet<string> _elapsedDataStyles = new(StringComparer.Ordinal);
    private readonly Dictionary<string, NumberStyle> _numberStyles = new(StringComparer.Ordinal);
    private readonly Dictionary<string, CellLook> _looks = new(StringComparer.Ordinal);
    private string? _tableStyle; // the table style whose properties are being read
    private NumberStyle? _number; // the number style being read

    /// <summary>What a cell style makes of values: times as elapsed time, whole numbers with leading zeros.</summary>
    public readonly record struct CellLook(bool Elapsed, ExcelZeroPadding? Zeros);

    /// <summary>A <c>number:number-style</c>: its number's digits and hyphens, and the styles it hands some values to.</summary>
    private sealed class NumberStyle(string name)
    {
        public string Name { get; } = name;
        public int Digits;
        public List<int> Hyphens { get; } = [];
        public List<(string Condition, string Style)> Maps { get; } = [];

        /// <summary>Text shown before the number, inside it and after it: what the text read next belongs to.</summary>
        public int Embedded = -1;
        public bool InText, Numbered, Minus, Other;

        // A minus sign before the number is the sign of negative numbers, where others have a style of their own.
        public uint Layout => Other || !Numbered || (Minus && Maps.Count == 0) ? 0 : ExcelZeroPadding.Layout(Digits, [.. Hyphens]);
    }

    /// <summary>The null date is 1904-01-01 (serial numbers count from it, as in Excel's 1904 system).</summary>
    public bool Date1904 { get; private set; }

    /// <summary>Takes in a start or end element of a styles or settings section.</summary>
    public void Observe(ref XmlSpanScanner<ExcelXml> x)
    {
        if (_number is { } number)
        {
            InNumberStyle(number, ref x);
            return;
        }
        if (x.Token == XmlToken.EndElement)
        {
            if (x.Is("style"u8)) _tableStyle = null;
            return;
        }
        if (x.Token != XmlToken.StartElement) return;
        var name = x.LocalName;
        if (name.SequenceEqual("style"u8))
        {
            if (!x.TryGetAttribute("name"u8, out var n) || !x.TryGetAttribute("family"u8, out var family)) return;
            if (family.SequenceEqual("table-cell"u8))
            {
                string? data = x.TryGetAttribute("data-style-name"u8, out var d) ? XmlText.DecodeString<ExcelXml>(d) : null;
                string? parent = x.TryGetAttribute("parent-style-name"u8, out var p) ? XmlText.DecodeString<ExcelXml>(p) : null;
                _cellStyles[XmlText.DecodeString<ExcelXml>(n)] = (data, parent);
            }
            else if (family.SequenceEqual("table"u8) && !x.IsEmptyElement)
            {
                _tableStyle = XmlText.DecodeString<ExcelXml>(n);
            }
        }
        else if (name.SequenceEqual("table-properties"u8))
        {
            if (_tableStyle is not null && x.TryGetAttribute("display"u8, out var display) && !ExcelXml.ParseBoolean(display))
                _hiddenTables.Add(_tableStyle);
        }
        else if (name.SequenceEqual("number-style"u8))
        {
            if (!x.IsEmptyElement && x.TryGetAttribute("name"u8, out var n)) _number = new(XmlText.DecodeString<ExcelXml>(n));
        }
        else if (name.SequenceEqual("time-style"u8))
        {
            if (x.TryGetAttribute("name"u8, out var n) && x.TryGetAttribute("truncate-on-overflow"u8, out var t) && !ExcelXml.ParseBoolean(t))
                _elapsedDataStyles.Add(XmlText.DecodeString<ExcelXml>(n));
        }
        else if (name.SequenceEqual("null-date"u8))
        {
            Date1904 = x.TryGetAttribute("date-value"u8, out var date) && XmlText.Trim(date).StartsWith("1904-01-01"u8);
        }
    }

    // What a number style holds: one number, with text inside or around it, colours, and maps of values to other styles.
    private void InNumberStyle(NumberStyle style, ref XmlSpanScanner<ExcelXml> x)
    {
        switch (x.Token)
        {
            case XmlToken.EndElement:
                style.Embedded = -1;
                style.InText = false;
                if (!x.Is("number-style"u8)) return;
                _numberStyles[style.Name] = style;
                _number = null;
                return;
            case XmlToken.Text when style.Embedded >= 0:
                if (x.Text.SequenceEqual("-"u8)) style.Hyphens.Add(style.Embedded);
                else style.Other = true;
                return;
            case XmlToken.Text when style.InText:
                if (!style.Numbered && !style.Minus && x.Text.SequenceEqual("-"u8)) style.Minus = true;
                else style.Other = true;
                return;
            case XmlToken.StartElement when x.Is("number"u8):
                style.Other |= style.Numbered || !Zero(ref x, "decimal-places"u8) || !Zero(ref x, "max-blank-integer-digits"u8)
                    || (x.TryGetAttribute("grouping"u8, out var grouping) && ExcelXml.ParseBoolean(grouping))
                    || x.TryGetAttribute("display-factor"u8, out _) || !x.TryGetAttribute("min-integer-digits"u8, out var digits)
                    || !ExcelXml.TryParseInt(digits, out style.Digits);
                style.Numbered = true;
                return;
            case XmlToken.StartElement when x.Is("embedded-text"u8):
                if (x.TryGetAttribute("position"u8, out var at) && ExcelXml.TryParseInt(at, out int position) && position > 0 && !x.IsEmptyElement) style.Embedded = position;
                else style.Other = true;
                return;
            case XmlToken.StartElement when x.Is("text"u8):
                style.InText = !x.IsEmptyElement;
                return;
            case XmlToken.StartElement when x.Is("map"u8):
                if (x.TryGetAttribute("condition"u8, out var condition) && x.TryGetAttribute("apply-style-name"u8, out var applied))
                    style.Maps.Add((XmlText.DecodeString<ExcelXml>(condition), XmlText.DecodeString<ExcelXml>(applied)));
                return;
            case XmlToken.StartElement when !x.Is("text-properties"u8) && !x.Is("fill-character"u8):
                style.Other = true; // a fraction, an exponent
                return;
        }

        static bool Zero(ref XmlSpanScanner<ExcelXml> x, ReadOnlySpan<byte> attribute) =>
            !x.TryGetAttribute(attribute, out var value) || (ExcelXml.TryParseInt(value, out int n) && n == 0);
    }

    // The leading zeros a number style shows: the styles it maps values to, asked in order, then its own.
    private ExcelZeroPadding? Zeros(string dataStyle)
    {
        if (!_numberStyles.TryGetValue(dataStyle, out var style)) return null;
        List<ExcelZeroPadding.Section> sections = [];
        foreach (var (condition, applied) in style.Maps)
        {
            // value()<=999
            string text = condition.Replace(" ", "");
            if (!text.StartsWith("value()", StringComparison.Ordinal)
                || !ExcelZeroPadding.TryCondition(text.AsSpan("value()".Length), out var when, out double limit)) return null;
            sections.Add(new(when, limit, _numberStyles.TryGetValue(applied, out var other) ? other.Layout : 0));
        }
        return ExcelZeroPadding.Of([.. sections, new(ExcelZeroPadding.Comparison.Always, 0, style.Layout)]);
    }

    /// <summary>Whether a sheet with this table style is hidden.</summary>
    public bool IsHidden(string? tableStyle) => tableStyle is not null && _hiddenTables.Contains(tableStyle);

    /// <summary>What a cell style makes of values (its own data style or its parents').</summary>
    public CellLook Look(string? cellStyle)
    {
        if (cellStyle is null) return default;
        if (_looks.TryGetValue(cellStyle, out CellLook known)) return known;
        CellLook look = default;
        string? style = cellStyle;
        for (int hops = 0; style is not null && hops < 64 && _cellStyles.TryGetValue(style, out var s); hops++)
        {
            if (s.DataStyle is not null)
            {
                look = new(_elapsedDataStyles.Contains(s.DataStyle), Zeros(s.DataStyle));
                break;
            }
            style = s.Parent;
        }
        _looks[cellStyle] = look;
        return look;
    }
}
