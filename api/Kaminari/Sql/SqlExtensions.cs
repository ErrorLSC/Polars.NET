using System.Diagnostics.CodeAnalysis;
using Kaminari.Sazanami.Data.Generated;

namespace Kaminari.Sql;

/// <summary>SQL over one frame, whose rows are the table <c>self</c>: <c>sales.Sql("SELECT region, sum(amount) AS total FROM self GROUP BY region")</c>. A <see cref="SqlCatalog"/> has more tables, functions, a time zone.</summary>
public static class SqlExtensions
{
    private const string Self = "self";

    /// <summary>A query written in SQL over the frame's rows, the table <c>self</c>; it runs when its rows are asked for.</summary>
    /// <param name="frame">The rows.</param>
    /// <param name="sql">One query (<c>SELECT</c>, <c>WITH</c>).</param>
    /// <param name="parameters">The values of the <c>@name</c>s in the text, as <see cref="SqlCatalog.Query(string, ReadOnlySpan{ValueTuple{string, object}})"/> takes them.</param>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException">The text is not a query over this table, or names a parameter not given: the message shows the place.</exception>
    /// <exception cref="ArgumentException">A parameter is not in the text, given twice, or of a type SQL has no value of.</exception>
    public static Query Sql(this DataFrame frame, string sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => Over(frame).Query(sql, parameters);

    /// <summary>The same, written as an interpolated text whose values are parameters: <c>sales.Sql($"SELECT * FROM self WHERE day >= {day}")</c>.</summary>
    /// <inheritdoc cref="Sql(DataFrame, string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public static Query Sql(this DataFrame frame, SqlInterpolatedStringHandler sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => Over(frame).Query(sql, parameters);

    /// <summary>A query written in SQL over the frame's rows, the table <c>self</c>, whose columns are the members of <typeparamref name="T"/>; it runs when its rows are asked for.</summary>
    /// <inheritdoc cref="Sql(DataFrame, string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public static Query Sql<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(this DataFrame<T> frame, string sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => Over(frame).Query(sql, parameters);

    /// <summary>The same, written as an interpolated text whose values are parameters: <c>sales.Sql($"SELECT * FROM self WHERE day >= {day}")</c>.</summary>
    /// <inheritdoc cref="Sql(DataFrame, string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public static Query Sql<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(this DataFrame<T> frame, SqlInterpolatedStringHandler sql, params ReadOnlySpan<(string Name, object? Value)> parameters) => Over(frame).Query(sql, parameters);

    /// <summary>The interpolated form for F# (see <see cref="SqlCatalog.QueryInterpolated"/>): <c>sales.SqlInterpolated($"SELECT * FROM self WHERE day >= {day}")</c>.</summary>
    /// <inheritdoc cref="Sql(DataFrame, string, ReadOnlySpan{ValueTuple{string, object}})"/>
    public static Query SqlInterpolated(this DataFrame frame, FormattableString sql) => Over(frame).QueryInterpolated(sql);

    /// <inheritdoc cref="SqlInterpolated(DataFrame, FormattableString)"/>
    public static Query SqlInterpolated<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(this DataFrame<T> frame, FormattableString sql) => Over(frame).QueryInterpolated(sql);

    private static SqlCatalog Over(DataFrame frame)
    {
        SqlCatalog catalog = new();
        catalog.Add(Self, frame);
        return catalog;
    }

    private static SqlCatalog Over<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(DataFrame<T> frame)
    {
        SqlCatalog catalog = new();
        catalog.Add(Self, frame);
        return catalog;
    }
}
