using System.Text;

namespace Kaminari.Sazanami.Display;

/// <summary>A column of a <see cref="TextTable"/>, each of its texts on one line (<see cref="CellText.OneLine"/>).</summary>
/// <param name="Name">Its name.</param>
/// <param name="Type">Its type, shown below the name.</param>
/// <param name="IsNumber">Whether its values stand at the right.</param>
/// <param name="Cells">Its values.</param>
internal sealed record TextColumn(string Name, string Type, bool IsNumber, string[] Cells)
{
    /// <summary>The cells the column needs for none of its texts to be cut.</summary>
    public int Width { get; } = Cells.Append(Name).Append(Type).Max(static text => CellText.Width(text));
}

/// <summary>
/// Columns of text in a frame of lines, for a terminal. Where they are too wide for it, long texts are cut, down to <see cref="Narrow"/> cells; where that is not enough, columns in the
/// middle are left out.
/// </summary>
internal static class TextTable
{
    /// <summary>The cells a column keeps at least, where it needs them: a UUID is whole.</summary>
    public const int Narrow = 36;

    /// <summary>The narrowest table there is: one column cut to <see cref="Narrow"/>, and the sign for those left out.</summary>
    public const int MinWidth = 1 + Narrow + 3 + 4;

    /// <summary>The table, a line end behind each line, and how many of the columns it shows.</summary>
    /// <param name="count">How many columns there are, one at least.</param>
    /// <param name="column">The column at a place, asked for only where it may be shown.</param>
    /// <param name="gap">The place among the rows where some were left out; null: none were.</param>
    /// <param name="width">The cells a line may have (<see cref="MinWidth"/> at least).</param>
    public static (string Text, int Columns) Format(int count, Func<int, TextColumn> column, int? gap, int width)
    {
        width = Math.Max(width, MinWidth);
        // The columns from both ends, one by one, as long as they fit when cut; a column takes its width, a space at either side and a line.
        List<TextColumn> first = [column(0)], last = [];
        int left = width - 1 - Taken(first[0], Narrow);
        while (first.Count + last.Count < count)
        {
            bool isLast = last.Count < first.Count;
            TextColumn next = column(isLast ? count - 1 - last.Count : first.Count);
            // (Room for the sign of those left out, but where this is the only one missing.)
            int room = first.Count + last.Count + 1 == count ? left : left - 4;
            if (Taken(next, Narrow) > room) break;
            left -= Taken(next, Narrow);
            (isLast ? last : first).Add(next);
        }
        bool isWhole = first.Count + last.Count == count;
        last.Reverse();
        TextColumn[] shown = [.. first, .. last];
        int most = Narrow, widest = shown.Max(static c => c.Width), all = width - 1 - (isWhole ? 0 : 4);
        while (most < widest && shown.Sum(c => Taken(c, most + 1)) <= all) most++;

        (int Width, bool IsNumber)[] shape = [.. shown.Select(c => (Math.Min(c.Width, most), c.IsNumber))];
        StringBuilder text = new();
        Rule('┌', '┬', '┐');
        Line(static c => c.Name);
        Line(static c => c.Type);
        Rule('├', '┼', '┤');
        int rows = shown[0].Cells.Length;
        for (int row = 0; row <= rows; row++)
        {
            if (row == gap) Line(static _ => ValueText.Rest);
            if (row < rows) Line(c => c.Cells[row]);
        }
        Rule('└', '┴', '┘');
        return (text.ToString(), shown.Length);

        static int Taken(TextColumn column, int most) => Math.Min(column.Width, most) + 3;

        void Rule(char left, char middle, char right)
        {
            text.Append(left);
            for (int c = 0; c < shape.Length; c++)
            {
                if (c > 0) text.Append(middle);
                if (!isWhole && c == first.Count) text.Append('─', 3).Append(middle);
                text.Append('─', shape[c].Width + 2);
            }
            if (!isWhole && last.Count == 0) text.Append(middle).Append('─', 3);
            text.Append(right).Append('\n');
        }

        void Line(Func<TextColumn, string> of)
        {
            for (int c = 0; c < shape.Length; c++)
            {
                if (!isWhole && c == first.Count) text.Append("│ ").Append(ValueText.Rest).Append(' ');
                string cell = CellText.Cut(of(shown[c]), most);
                int blank = shape[c].Width - CellText.Width(cell);
                text.Append("│ ").Append(' ', shape[c].IsNumber ? blank : 0).Append(cell).Append(' ', shape[c].IsNumber ? 0 : blank).Append(' ');
            }
            if (!isWhole && last.Count == 0) text.Append("│ ").Append(ValueText.Rest).Append(' ');
            text.Append("│\n");
        }
    }
}
