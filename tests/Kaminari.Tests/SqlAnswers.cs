using System.Collections;
using System.Data.Common;
using System.Globalization;
using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>What a statement answers, as one text to write beside it: the values of a row with <c>|</c> between them, its rows with <c>/</c>.</summary>
internal static class SqlAnswers
{
    public static string Of(string sql)
    {
        using SqlCatalog catalog = new();
        using DbDataReader reader = catalog.Query(sql).ToDataReader();
        List<string> rows = [];
        while (reader.Read()) rows.Add(string.Join('|', Enumerable.Range(0, reader.FieldCount).Select(i => Text(reader.GetValue(i)))));
        return string.Join('/', rows);
    }

    /// <summary>A list as <c>[1, NULL]</c>, a struct as the list of its values, a map as <c>{k=v}</c>; bytes in hexadecimal digits, times as ISO has them.</summary>
    private static string Text(object? value) => value switch
    {
        null or DBNull => "NULL",
        string text => text,
        bool flag => flag ? "true" : "false",
        byte[] bytes => Convert.ToHexString(bytes),
        DateTime time => time.ToString("yyyy-MM-dd HH:mm:ss.FFFFFF", CultureInfo.InvariantCulture),
        DateOnly day => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        IDictionary map => $"{{{string.Join(", ", map.Keys.Cast<object>().Select(key => $"{Text(key)}={Text(map[key])}"))}}}",
        IEnumerable items => $"[{string.Join(", ", items.Cast<object?>().Select(Text))}]",
        _ => Convert.ToString(value, CultureInfo.InvariantCulture)!,
    };
}
