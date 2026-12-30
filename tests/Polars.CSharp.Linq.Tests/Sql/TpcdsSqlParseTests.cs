using System.Text.Json.Nodes;
using DuckDB.NET.Data;
using Kaminari.Samidare.Sql;

namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>
/// The SQL parser reads DuckDB's 99 TPC-DS texts as DuckDB does: each query, written back fully parenthesized, is
/// the same syntax tree for DuckDB (json_serialize_sql, source locations and the case of type names left out) as the original text. A wrong
/// precedence or a misread clause changes the tree.
/// </summary>
[Trait("Category", "Sql")]
public class TpcdsSqlParseTests
{
    public static TheoryData<int> Queries => [.. Enumerable.Range(1, 99)];

    internal static string Text(int n) => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Sql", "Tpcds", $"q{n:00}.sql"));

    [Theory]
    [MemberData(nameof(Queries))]
    public void Query_groups_as_DuckDB_reads_it(int n)
    {
        var text = Text(n);
        var formatted = SqlFormat.query(SqlParser.parseQuery(SqlDialect.Standard, text));
        var expected = DuckDbTree(text);
        var actual = DuckDbTree(formatted);
        Assert.True(JsonNode.DeepEquals(expected, actual), $"Q{n} reads differently:\n{formatted}");
    }

    static JsonNode DuckDbTree(string sql)
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT json_serialize_sql(CAST($sql AS VARCHAR))";
        command.Parameters.Add(new DuckDBParameter("sql", sql));
        var json = JsonNode.Parse((string)command.ExecuteScalar()!)!;
        Assert.False((bool)json["error"]!, $"DuckDB cannot read the text: {json}\n{sql}");
        return WithoutLocations(json);
    }

    static JsonNode WithoutLocations(JsonNode node)
    {
        switch (node)
        {
            case JsonObject o:
                o.Remove("query_location");
                o.Remove("query_location_length");
                // The name of a type, as it is written: in any case the same type.
                if (o["type_expr"] is JsonObject type)
                {
                    type.Remove("qualified_name");
                    type["type_name"] = ((string)type["type_name"]!).ToUpperInvariant();
                }
                foreach (var (_, value) in o.ToList())
                    if (value is not null) WithoutLocations(value);
                // a UNION ALL b UNION ALL c is one node of three, and one of two in parentheses: what stands on the left is taken in, as it is read.
                if (IsPlainUnion(o) && o["children"] is JsonArray { Count: > 1 } parts && parts[0] is JsonObject first && IsPlainUnion(first) && first["modifiers"] is JsonArray { Count: 0 }
                    && (bool)first["setop_all"]! == (bool)o["setop_all"]! && first["children"] is JsonArray before)
                {
                    o["children"] = new JsonArray([.. before.Concat(parts.Skip(1)).Select(part => part!.DeepClone())]);
                }
                break;
            case JsonArray a:
                foreach (var value in a)
                    if (value is not null) WithoutLocations(value);
                break;
        }
        return node;
    }

    static bool IsPlainUnion(JsonObject node) =>
        (string)node["setop_type"] == "UNION" && node["cte_map"]?["map"] is JsonArray { Count: 0 };
}
