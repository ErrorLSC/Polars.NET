using System.Data;
using System.Globalization;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Data.Building;

namespace Kaminari.Sazanami.Data.Database;

/// <summary>
/// The values of a Microsoft.Data.Sqlite reader. SQLite types values, not columns: the provider says what the current
/// row holds (<c>GetFieldType</c>), and its typed getters convert any value without a word (<c>GetInt64</c> of 2.75 is 2,
/// of <c>'abc'</c> 0). So a column's type comes from its first rows together, and a later value is taken as that type
/// only when it is the same value.
/// </summary>
internal static class SqliteValues
{
    /// <summary>The rows read before the types are settled.</summary>
    public const int LookAhead = 10_000;

    public static bool Gives(IDataReader reader) => reader.GetType().Namespace == "Microsoft.Data.Sqlite";

    /// <summary>
    /// The type that holds each value of column <paramref name="ordinal"/> in <paramref name="rows"/> exactly: integers
    /// with reals are doubles, numbers with text are text, text with blobs is binary; <paramref name="declared"/> when all are null.
    /// </summary>
    /// <exception cref="InvalidDataException">The column holds blobs and numbers.</exception>
    public static IArrowType TypeOf(string name, int ordinal, List<object?[]> rows, IArrowType declared)
    {
        bool integers = false, reals = false, text = false, blobs = false;
        foreach (object?[] row in rows)
        {
            switch (row[ordinal])
            {
                case long: integers = true; break;
                case double: reals = true; break;
                case string: text = true; break;
                case byte[]: blobs = true; break;
            }
        }
        if (blobs && (integers || reals))
            throw new InvalidDataException($"Column '{name}' holds both blobs and numbers, which no column type keeps apart: cast it in the query.");
        return blobs ? BinaryViewType.Default
            : text ? StringViewType.Default
            : reals ? DoubleType.Default
            : integers ? Int64Type.Default
            : declared;
    }

    /// <summary><paramref name="value"/> as a value of <paramref name="type"/>, or null when it would not be the same value.</summary>
    public static object? As(IArrowType type, object value) => (type, value) switch
    {
        (Int64Type, long) or (DoubleType, double) or (StringViewType, string) or (BinaryViewType, byte[]) => value,
        (Int64Type, double real) when real is >= -TwoTo63 and < TwoTo63 && Math.Truncate(real) == real => (long)real,
        (DoubleType, long integer) when IsExact(integer) => (double)integer,
        (StringViewType, long integer) => integer.ToString(CultureInfo.InvariantCulture),
        (StringViewType, double real) => real.ToString("R", CultureInfo.InvariantCulture),
        (BinaryViewType, string characters) => Encoding.UTF8.GetBytes(characters),
        _ => null,
    };

    private const double TwoTo63 = 9223372036854775808.0;

    private static bool IsExact(long integer) =>
        integer is >= -(1L << 53) and <= 1L << 53 || ((double)integer is < TwoTo63 and var real && (long)real == integer);

    /// <summary>The storage class of <paramref name="value"/>, as SQLite names it, and the value.</summary>
    public static string Describe(object value) => value switch
    {
        long integer => $"the INTEGER {integer.ToString(CultureInfo.InvariantCulture)}",
        double real => $"the REAL {real.ToString("R", CultureInfo.InvariantCulture)}",
        string characters => $"the TEXT '{(characters.Length <= 40 ? characters : characters[..40] + "...")}'",
        _ => "a BLOB",
    };
}

/// <summary>A column of a Microsoft.Data.Sqlite reader: <paramref name="inner"/> builds it, of values that are <paramref name="type"/>'s.</summary>
internal sealed class SqliteColumnBuilder(ColumnBuilder inner, string name, IArrowType type, bool settled) : ColumnBuilder
{
    private long _row;

    /// <summary>The value as it is stored: one call, which asks SQLite once what the row holds (a typed getter would convert).</summary>
    public override void Add(IDataReader reader, int ordinal) =>
        AddObject(reader.GetValue(ordinal) is var value and not DBNull ? value : null);

    public override void AddObject(object? value)
    {
        _row++;
        inner.AddObject(value is null ? null : SqliteValues.As(type, value) ?? throw Misfit(value));
    }

    private InvalidDataException Misfit(object value) => new(
        $"Column '{name}' was read as {type.Name}, after its first {SqliteValues.LookAhead} rows, but row {_row} holds {SqliteValues.Describe(value)}. "
        + (settled
            ? "SQLite types values, not columns: cast the column in the query, e.g. CAST(... AS REAL) or CAST(... AS TEXT)."
            : "Those rows are all null, and SQLite gives such a column no type: let the query return a row with a value first."));

    public override IArrowArray Build() => inner.Build();
}
