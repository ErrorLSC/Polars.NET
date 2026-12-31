using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Display;

namespace Kaminari;

/// <summary>Rows as a table of text: the first and the last of them, below their columns' names and types.</summary>
internal static class FrameText
{
    /// <summary>How many rows are shown where nothing is said.</summary>
    public const int Rows = 10;

    /// <summary>The cells of a line where no terminal says how many it has.</summary>
    private const int Width = 120;

    /// <summary>The table.</summary>
    /// <param name="rows">The rows.</param>
    /// <param name="schema">Their columns.</param>
    /// <param name="nodes">How the members of the rows' type are laid out, column by column; null: they have none.</param>
    /// <param name="most">How many rows are shown at most: of more, half from the start and half from the end.</param>
    /// <param name="width">The cells a line may have.</param>
    /// <param name="areFirst">Whether the rows are the first of a query's, one more than <paramref name="most"/> where it has more: they are shown from the start alone.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="most"/> is negative.</exception>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public static string Of(HeldRows rows, TableSchema schema, IReadOnlyList<RowNode>? nodes, int most, int width = Width, bool areFirst = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(most, "rows");
        using IDisposable held = rows.Hold();
        int count = (int)Math.Min(rows.Count, most), head = rows.Count <= most || areFirst ? count : count - count / 2;
        (int Batch, int Row)[] places = [.. Enumerable.Range(0, count).Select(i => rows.Find(i < head ? i : rows.Count - count + i))];
        bool isPart = count < rows.Count;
        var (table, columns) = schema.Count == 0 ? ("", 0) : TextTable.Format(schema.Count, Column, isPart && count > 0 ? head : null, width);
        return table + Summary();

        TextColumn Column(int at)
        {
            Field field = rows.Schema.FieldsList[at];
            IArrowType type = field.DataType is DictionaryType dictionary ? dictionary.ValueType : field.DataType;
            string[] cells = [.. places.Select(p => CellText.OneLine(ValueText.Of(rows[p.Batch].Column(at), p.Row, field, nodes?[at], quoted: false, width)))];
            bool isDecimal = type is Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type;
            if (isDecimal) TrimZeros(cells, ArrowTypes.DecimalParameters(type).Scale);
            return new(CellText.OneLine(schema[at].Name), CellText.OneLine(schema[at].TypeText), isDecimal || type is NumberType and not BooleanType, cells);
        }

        // The zeros all of a column's decimals end in, but for two places: .NET's have 18 of them in memory. The points stay below each other.
        static void TrimZeros(string[] cells, int scale)
        {
            int zeros = cells.Where(static cell => cell != "null").Select(static cell => cell.Length - cell.AsSpan().TrimEnd('0').Length).Append(scale - 2).Min();
            if (zeros <= 0) return;
            for (int i = 0; i < cells.Length; i++)
            {
                if (cells[i] != "null") cells[i] = cells[i][..^zeros];
            }
        }

        // 1,500 rows, 40 columns (10 rows and 8 columns shown)
        string Summary()
        {
            string all = $"{(isPart && areFirst ? $"the first {Number(count, "row")}" : Number(rows.Count, "row"))}, {Number(schema.Count, "column")}";
            string[] shown = [.. isPart && !areFirst ? [Number(count, "row")] : (string[])[], .. columns < schema.Count ? [Number(columns, "column")] : (string[])[]];
            return shown.Length == 0 ? all : $"{all} ({string.Join(" and ", shown)} shown)";
        }

        static string Number(long count, string what) => string.Create(CultureInfo.InvariantCulture, $"{count:N0} {what}{(count == 1 ? "" : "s")}");
    }

    /// <summary>The cells of a line on the console, or as many as a text has where it goes to a file.</summary>
    public static int ConsoleWidth()
    {
        try
        {
            // (One less: a line that fills the last cell goes on to the next on some.)
            return !Console.IsOutputRedirected && Console.WindowWidth is > 1 and var cells ? cells - 1 : Width;
        }
        catch (Exception e) when (e is IOException or PlatformNotSupportedException)
        {
            return Width;
        }
    }
}
