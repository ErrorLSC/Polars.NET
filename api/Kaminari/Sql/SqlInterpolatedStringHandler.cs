using System.Collections;
using System.ComponentModel;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using Kaminari.Samidare.Sql;

namespace Kaminari.Sql;

/// <summary>
/// What the compiler makes of an interpolated text given to <see cref="SqlCatalog.Query(SqlInterpolatedStringHandler, ReadOnlySpan{ValueTuple{string, object}})"/>: the SQL, and the values of its holes, which are never written into it.
/// Not to be made by hand.
/// </summary>
[InterpolatedStringHandler, EditorBrowsable(EditorBrowsableState.Never)]
public readonly struct SqlInterpolatedStringHandler
{
    private const int LongestWritten = 60;

    private readonly StringBuilder _text;
    private readonly List<SqlHole> _holes;

    /// <summary>Made by the compiler.</summary>
    public SqlInterpolatedStringHandler(int literalLength, int formattedCount)
    {
        _text = new(literalLength + formattedCount * 8);
        _holes = new(formattedCount);
    }

    internal string Text => _text.ToString();

    internal SqlHole[] Holes => [.. _holes];

    /// <summary>The SQL between the holes.</summary>
    public void AppendLiteral(string value) => _text.Append(value);

    /// <summary>The value of a hole.</summary>
    public void AppendFormatted<T>(T value, [CallerArgumentExpression(nameof(value))] string written = "")
    {
        if (value is null && typeof(T) != typeof(string) && typeof(IEnumerable).IsAssignableFrom(typeof(T))) throw new ArgumentNullException(written, "The list is null: give an empty one for no values.");
        AppendHole(value, written);
    }

    private const string AsItIs = "A value of a query is a parameter, given as it is and without quotes: WHERE day >= {day}. It takes no format and no width; where a text of it is meant, make that: {day.ToString(\"yyyy-MM\")}.";

    /// <summary>Not to be called: a value takes no format.</summary>
    [Obsolete(AsItIs, error: true)]
    public void AppendFormatted<T>(T value, string? format, int alignment = 0) => throw new NotSupportedException(AsItIs);

    /// <summary>Not to be called: a value takes no width.</summary>
    [Obsolete(AsItIs, error: true)]
    public void AppendFormatted<T>(T value, int alignment) => throw new NotSupportedException(AsItIs);

    // The hole is written into the text as it was written in the code, in one line and not too long: what is told of it shows the place.
    private void AppendHole(object? value, string written)
    {
        string line = string.Join(' ', written.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));
        if (line.Length > LongestWritten) line = $"{line.AsSpan(0, LongestWritten - 3)}...";
        int start = _text.Length;
        _text.Append('{').Append(line).Append('}');
        _holes.Add(new(start, _text.Length - start, value));
    }

    /// <summary>The same of a <see cref="FormattableString"/>, whose holes are numbered.</summary>
    internal static SqlInterpolatedStringHandler Of(FormattableString sql)
    {
        SqlInterpolatedStringHandler made = new(sql.Format.Length, sql.ArgumentCount);
        ReadOnlySpan<char> rest = sql.Format;
        while (rest.IndexOfAny('{', '}') is >= 0 and var brace)
        {
            made._text.Append(rest[..brace]);
            // A brace written twice is one.
            if (brace + 1 < rest.Length && rest[brace + 1] == rest[brace])
            {
                made._text.Append(rest[brace]);
                rest = rest[(brace + 2)..];
                continue;
            }
            int end = rest.IndexOf('}');
            ReadOnlySpan<char> hole = rest[(brace + 1)..end];
            if (!int.TryParse(hole, NumberStyles.None, CultureInfo.InvariantCulture, out int index)) throw new FormatException($"A value of a query is given as it is, without a width or a format: {{{hole}}}.");
            made.AppendHole(sql.GetArgument(index), hole.ToString());
            rest = rest[(end + 1)..];
        }
        made._text.Append(rest);
        return made;
    }
}
