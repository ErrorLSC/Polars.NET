using Apache.Arrow;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Display;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;
using Kaminari.Sql;

namespace Kaminari;

/// <summary>What the columns of rows hold, by one query over all of them.</summary>
internal static class Summary
{
    /// <summary>A row for each column; without <paramref name="async"/> the task is done when it returns.</summary>
    /// <param name="rows">The rows.</param>
    /// <param name="schema">Their columns as they are to be described, in the query's order.</param>
    /// <param name="async">Whether to await the sources.</param>
    /// <param name="cancellationToken">Gives up.</param>
    public static async ValueTask<DataFrame<ColumnSummary>> OfAsync(Query rows, TableSchema schema, bool async, CancellationToken cancellationToken)
    {
        SqlCatalog catalog = new();
        catalog.Add("rows", rows);
        string values = string.Concat(schema.Select(static (c, i) => Aggregates(c, i)));
        using DataFrame found = await catalog.Query("SELECT count(*) AS \"rows\"" + values + " FROM rows").CollectAsync(async, cancellationToken).ConfigureAwait(false);
        RecordBatch row = found.Rows[0];
        long count = Number("rows");
        return DataFrame.From(schema.Select(Described));

        ColumnSummary Described(ColumnInfo column, int at)
        {
            long there = Number($"count{at}");
            DoubleArray mean = (DoubleArray)row.Column(row.Schema.GetFieldIndex($"mean{at}"));
            return new(column.Name, column.TypeText, there, count - there, Number($"distinct{at}"), Text($"min{at}"), Text($"max{at}"), mean.GetValue(0));
        }

        long Number(string name) => row.Column(row.Schema.GetFieldIndex(name)).GetInt64Value(0)!.Value;

        // (A text as it is, without the quotes an empty one is shown in.)
        string? Text(string name)
        {
            int at = row.Schema.GetFieldIndex(name);
            IArrowArray value = row.Column(at);
            return value.IsNull(0) ? null : value.GetStringValue(0) ?? ValueText.Of(value, 0, row.Schema.FieldsList[at], most: int.MaxValue / 2);
        }
    }

    private static string Aggregates(ColumnInfo column, int at)
    {
        string name = $"\"{column.Name.Replace("\"", "\"\"")}\"";
        bool hasOrder = column.Type is { } type && type != typeof(object) && type != typeof(Variant) && type != typeof(Wkb);
        // (A decimal's mean is worked out exactly. With a Half the engine does not compute.)
        string? mean = column.Type is not { } of ? null
            : of == typeof(decimal) || of == typeof(Int128) || of == typeof(UInt128) ? name
            : of.IsPrimitive && of != typeof(bool) ? $"CAST({name} AS DOUBLE)"
            : null;
        return $"""
            , count({name}) AS count{at}, count(DISTINCT {name}) AS distinct{at},
            {(hasOrder ? $"min({name})" : "NULL::VARCHAR")} AS min{at}, {(hasOrder ? $"max({name})" : "NULL::VARCHAR")} AS max{at},
            {(mean is null ? "NULL::DOUBLE" : $"CAST(avg({mean}) AS DOUBLE)")} AS mean{at}
            """;
    }
}
