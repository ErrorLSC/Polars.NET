using Kaminari.Linq;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Queries over JSON, by formats and with parameters, as someone wrote them who knew the names of the functions alone: each one runs.</summary>
public sealed class SqlWrittenBlindTests
{
    public sealed record Event(int Id, DateTime At, string Payload);

    public sealed record Person(int Id, string Name, DateOnly Born, decimal Balance, string[] Attrs);

    private static readonly SqlCatalog s_catalog = Catalog();

    private static SqlCatalog Catalog()
    {
        const string Payload = """{"user": {"id": 7, "name": "Ann", "tags": ["a","b"]}, "amount": 12.5, "items": [{"sku": "x1", "qty": 2}], "note": null, "ref.no": "R-1"}""";
        SqlCatalog catalog = new();
        catalog.Add("events", ((Event[])[new(1, new(2026, 1, 1), Payload), new(5, new(2026, 1, 2), Payload)]).AsQuery());
        catalog.Add("people", ((Person[])[new(7, "Ann", new(1990, 5, 1), 1234567.891m, ["""{"k":"color","v":"red"}"""]), new(8, "Bob", new(2000, 2, 29), -5m, [])]).AsQuery());
        return catalog;
    }

    public static TheoryData<string, string, object?> Queries => new()
    {
        { """SELECT id, json_extract_string(payload, '$.user.name') AS user_name FROM events""", "", null },
        { """SELECT id, payload->>'$.user.tags[0]' AS first_tag FROM events""", "", null },
        { """SELECT id, json_extract_string(payload, '$.items[#-1].sku') AS last_sku FROM events""", "", null },
        { """SELECT id, CAST(json_extract_string(payload, '$.amount') AS DECIMAL(12,2)) * 2 AS doubled FROM events""", "", null },
        { """SELECT id FROM events WHERE CAST(payload->>'$.amount' AS DOUBLE) > 10""", "", null },
        { """SELECT id, payload->>'$.user.name' AS name FROM events WHERE json_extract_string(payload, '$.user.name') = 'Ann'""", "", null },
        { """SELECT json_extract_string(payload, '$.user.name') AS name, COUNT(*) AS n, SUM(CAST(json_extract_string(payload, '$.amount') AS DECIMAL(12,2))) AS total FROM events GROUP BY 1""", "", null },
        { """SELECT id, json_extract_string(payload, '$."ref.no"') AS ref_no FROM events""", "", null },
        { """SELECT id, NOT json_exists(payload, '$.discount') AS no_discount FROM events""", "", null },
        { """SELECT id, json_type(payload, '$.note') AS note_type, json_extract_string(payload, '$.note') IS NULL AS note_is_null FROM events""", "", null },
        { """SELECT id, CASE WHEN json_valid(payload) THEN json_extract_string(payload, '$.user.id') END AS uid FROM events""", "", null },
        { """SELECT e.id, p.name FROM events e JOIN people p ON p.id = CAST(json_extract_string(e.payload, '$.user.id') AS INTEGER)""", "", null },
        { """SELECT p.id, list_filter(p.attrs, a -> json_extract_string(a, '$.k') = 'color') AS colors FROM people p""", "", null },
        { """SELECT id, list_transform(attrs, a -> json_extract_string(a, '$.v')) AS "values" FROM people""", "", null },
        { """SELECT id, 'user=' || json_extract_string(payload, '$.user.name') || ' ok' AS label FROM events""", "", null },
        { """SELECT id, payload->>'$.user.name' AS name FROM events WHERE id > @min_id""", "min_id", 3 },
        { """SELECT id FROM events WHERE payload->>'$.user.name' = $name""", "name", "Ann" },
        { """SELECT id, json_query(payload, '$.items') AS items FROM events WHERE json_extract_string(payload, '$.user.id') = $1""", "1", "7" },
        { """SELECT id FROM events WHERE json_array_length(payload, '$.user.tags') = ?""", "1", 2 },
        { """SELECT format('{:<12}|{:>8}', name, id) AS line FROM people""", "", null },
        { """SELECT format('{:,.2f}', CAST(balance AS DOUBLE)) AS money FROM people""", "", null },
        { """SELECT printf('%05d', id) AS padded_id, printf('%x', id) AS hex_id, printf('%.1f%%', CAST(balance AS DOUBLE)) AS pct FROM people""", "", null },
        { """SELECT name, date_sub('year', born, DATE '2026-12-31') AS years, date_sub('month', born, DATE '2026-12-31') % 12 AS months FROM people""", "", null },
        { """SELECT id, hash(name) AS h FROM people""", "", null },
        { """SELECT id, name FROM people ORDER BY random() LIMIT 5""", "", null },
        { """SELECT id, json_extract_string(payload, '$.items[0].qty')::INTEGER + 1 AS qty_plus FROM events""", "", null },
        { """SELECT id, json_keys(payload) AS keys FROM events""", "", null },
        { """SELECT id, json_value(payload, '$.user.name') AS v, json_extract_string(payload, '$.user.tags[#-1]') AS last_tag FROM events WHERE json_exists(payload, '$.user.tags[1]')""", "", null },
        { """SELECT printf('%s: %5.1f%%', name, CAST(balance AS DOUBLE) / SUM(CAST(balance AS DOUBLE)) OVER () * 100) AS share FROM people""", "", null },
    };

    [Theory]
    [MemberData(nameof(Queries))]
    public void Runs(string sql, string name, object? value)
    {
        using System.Data.Common.DbDataReader rows = (name.Length == 0 ? s_catalog.Query(sql) : s_catalog.Query(sql, (name, value))).ToDataReader();
        int count = 0;
        while (rows.Read()) count++;
        Assert.InRange(count, 1, 2);
    }
}
