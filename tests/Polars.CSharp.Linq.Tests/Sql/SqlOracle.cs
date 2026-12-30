#nullable enable
using System.Globalization;
using DuckDB.NET.Data;

namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>
/// DuckDB as the oracle of SQL tests: its rows for a query over Parquet tables, and how they are compared with an
/// engine's: integers, decimals, strings and dates exactly, floating values within 1e-9 relative; a double against a
/// decimal within one unit of the decimal's last digit. NULL only matches NULL. Inazuma.Tests links this file.
/// </summary>
public static class SqlOracle
{
    /// The small tables of the semantics tests (t, u, n), of the kernels' edges (txt, num, days, units, casts) and of maps (maps: Parquet MAP columns), written as Parquet by DuckDB into a directory.
    internal static void WriteTables(string dir)
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $$"""
            SET lambda_syntax = 'ENABLE_SINGLE_ARROW';
            CREATE TABLE t AS SELECT * FROM (VALUES
                (1, 1, 'apple', 1.50::DECIMAL(7,2), 2.0::DOUBLE, 1),
                (1, NULL, 'banana', NULL, NULL, 2),
                (1, 2, NULL, 2.25, 5.0, 3),
                (2, 2, 'apricot', 0.00, 'NaN'::DOUBLE, 1),
                (2, NULL, 'cherry', 4.10, 1.0, 2),
                (3, 3, 'a_b%c', NULL, NULL, 1)
            ) v(g, k, s, d, x, o);
            CREATE TABLE u AS SELECT * FROM (VALUES (1, 'one'), (2, 'two'), (NULL, 'none'), (2, 'deux')) v(k, label);
            COPY t TO '{{dir}}/t.parquet' (FORMAT parquet);
            COPY u TO '{{dir}}/u.parquet' (FORMAT parquet);
            COPY (SELECT * FROM (VALUES
                ('2020-01-01 10:00:00'::TIMESTAMP_NS, 1), ('2020-01-01 11:30:00'::TIMESTAMP_NS, 2), (NULL, 4), ('2020-01-01 13:00:00'::TIMESTAMP_NS, 8), ('2020-01-01 13:00:00'::TIMESTAMP_NS, 16)
            ) w(ts, v)) TO '{{dir}}/n.parquet' (FORMAT parquet);
            COPY (SELECT * FROM (VALUES ('  héllo wörld  '), ('xxabcxx'), (''), (NULL), ('a b a b'), ('日本語のテキスト'), ('a.b.c'), ('e' || chr(769) || 'x👨‍👩‍👧'), ('a much longer text than twelve bytes, xx')) w(s)) TO '{{dir}}/txt.parquet' (FORMAT parquet);
            COPY (SELECT * FROM (VALUES
                (-1.50::DECIMAL(7,2), -1.5::DOUBLE, -3), (1.50, 1.5, 3), (-0.25, -0.25, 0), (2.00, 2.0, 7), (0.00, 0.0, 1), (NULL, NULL, NULL), (-3.00, -3.0, -7),
                (7.75, 'NaN'::DOUBLE, 2), (100.10, 'Infinity'::DOUBLE, 5), (-100.10, '-Infinity'::DOUBLE, -5), (0.5, 0.5, 4), (4.00, 4.0, 9)
            ) w(v, f, i)) TO '{{dir}}/num.parquet' (FORMAT parquet);
            COPY (SELECT * FROM (VALUES ('12'), (' 7 '), ('+5'), ('-3'), ('1e3'), ('1.0'), ('1.5'), ('2.5e0'), ('00012'), ('-0'), (''), ('abc'), ('99999999999'), ('1234567'), ('1.'), (NULL),
                ('inf'), ('-Infinity'), ('NaN'), ('nan'), ('TRUE'), ('t'), ('F'), ('1'), ('0'), ('true'), ('false'), ('yes'), ('NO'), ('y'), ('n'),
                ('2024-02-29'), ('2024-02-29 13:45'), ('2024-02-29T13:45:56.789'), ('2024-02-30'), ('0401-10-31'), ('1969-12-31 23:59:59.5'), ('a text of more than twelve bytes')
            ) w(s)) TO '{{dir}}/casts.parquet' (FORMAT parquet);
            CREATE TABLE days AS SELECT * FROM (VALUES
                (DATE '2024-02-29', TIMESTAMP '2024-02-29 13:45:56.789'), (DATE '2023-12-31', TIMESTAMP '2023-12-31 23:59:59'), (DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00'),
                (DATE '1969-07-20', TIMESTAMP '1969-07-20 20:17:40.5'), (NULL, NULL), (DATE '2021-08-15', TIMESTAMP '2021-08-15 06:00:00'), (DATE '2023-01-31', TIMESTAMP '2023-01-31 12:00:00'),
                (DATE '1900-03-01', TIMESTAMP '1900-03-01 00:00:01'), (DATE '0401-10-31', TIMESTAMP '1601-10-31 01:02:03')
            ) w(d, ts);
            COPY days TO '{{dir}}/days.parquet' (FORMAT parquet);
            COPY (SELECT * FROM (VALUES (DATE '0001-01-01 (BC)'), (DATE '0044-03-15 (BC)'), (DATE '0101-06-01 (BC)'), (DATE '1001-12-31 (BC)'), (DATE '0001-01-01')) w(d)) TO '{{dir}}/bc.parquet' (FORMAT parquet);
            COPY (SELECT * FROM (VALUES
                (1, [3, 1, 2], ['b', 'a'], [1.50, 2.25]::DECIMAL(7,2)[], 2),
                (2, [5]::INTEGER[], ['x', NULL, 'x'], [NULL]::DECIMAL(7,2)[], 1),
                (3, NULL, NULL, NULL, NULL),
                (4, []::INTEGER[], []::VARCHAR[], []::DECIMAL(7,2)[], 0),
                (5, [4, NULL, 4, -1], ['日本', '', 'a much longer text than twelve bytes'], [0.00, -1.25, 9.75], 3),
                (6, [NULL, NULL]::INTEGER[], [NULL]::VARCHAR[], [3.10], 0)
            ) v(id, a, s, d, i)) TO '{{dir}}/arrays.parquet' (FORMAT parquet);
            COPY (SELECT id, len, list_transform(range(len), x -> ((id * 37 + x * 101) % 23 - 11) / 8.0)::FLOAT[] AS f, list_transform(range(len), x -> CASE WHEN id = 8 AND x = 2 THEN 'NaN'::DOUBLE ELSE ((id * 53 + x * 29) % 19 - 9) / 7.0 END)::DOUBLE[] AS d
                FROM (VALUES (1, 3), (2, 16), (3, 17), (5, 40), (6, 1), (8, 5), (9, 3), (10, 3), (11, 33)) v(id, len)) TO '{{dir}}/vectors.parquet' (FORMAT parquet);
            COPY (SELECT ts::TIMESTAMP_S AS s, ts::TIMESTAMP_MS AS ms, ts AS us FROM days) TO '{{dir}}/units.parquet' (FORMAT parquet);
            COPY (SELECT * FROM (VALUES
                (1, TIME '10:30:00', '10:30', 90), (2, TIME '00:00:00', '00:00:00', -90), (3, TIME '23:59:59.999999', '23:59:59.999999', 3000), (4, NULL, NULL, NULL),
                (5, TIME '10:30:00.5', '10:30:00.5', 0), (6, TIME '09:05:07.25', ' 09:05:07.25 ', -100000), (7, TIME '10:30:00', '10:30:00.000', 1440)
            ) w(id, c, s, m)) TO '{{dir}}/clock.parquet' (FORMAT parquet);
            COPY (SELECT id, make_timestamptz(epoch_us(w.tz)) AS tz, w.ts, w.s, w.tz::TIMESTAMP_MS AS ms FROM (VALUES
                (1, TIMESTAMP '2024-01-01 08:30:00', TIMESTAMP '2024-01-01 08:30:00', '2024-01-01 10:30:00+02'), (2, TIMESTAMP '2024-01-02 04:30:00.5', TIMESTAMP '2024-01-01 23:30:00.5', '2024-01-01 23:30:00.500-05:00'),
                (3, NULL, NULL, NULL), (4, TIMESTAMP '1969-07-20 20:17:40.25', TIMESTAMP '1969-07-20 16:17:40.25', '1969-07-20 20:17:40.25Z'), (5, TIMESTAMP '2024-03-10 06:59:59', TIMESTAMP '2024-03-10 02:30:00', '2024-03-10T01:59:59-05'),
                (6, TIMESTAMP '2024-03-10 07:00:00', TIMESTAMP '2024-03-10 03:00:00', '2024-03-10 03:00:00'), (7, TIMESTAMP '2024-11-03 05:30:00', TIMESTAMP '2024-11-03 01:30:00', '2024-11-03'),
                (8, TIMESTAMP '2024-11-03 06:30:00', TIMESTAMP '2024-11-03 01:30:00', 'none'), (9, TIMESTAMP '2050-07-01 00:00:00', TIMESTAMP '2050-06-30 20:00:00', '2050-07-01 05:45:00+05:45')
            ) w(id, tz, ts, s)) TO '{{dir}}/instants.parquet' (FORMAT parquet);
            COPY (SELECT id, u::UUID AS u, s FROM (VALUES
                (1, '47183823-2574-4bfd-b411-99ed177d3e43', '47183823-2574-4BFD-B411-99ED177D3E43'), (2, 'ff183823-2574-4bfd-b411-99ed177d3e43', '{00000000-0000-0000-0000-000000000001}'),
                (3, '47183823-2574-4bfd-b411-99ed177d3e42', '4718382325744bfdb41199ed177d3e43'), (4, NULL, NULL), (5, '00000000-0000-0000-0000-000000000001', 'none'),
                (6, '47183823-2574-4bfd-b411-99ed177d3e43', ''), (7, '23381847-7425-fd4b-b411-99ed177d3e43', '47183823-2574-4bfd-b411-99ed177d3e4')
            ) w(id, u, s)) TO '{{dir}}/uuids.parquet' (FORMAT parquet);
            COPY (SELECT * FROM (VALUES
                (1, MAP {'a': 1, 'b': 2}, MAP {1: 'one', 2: 'two'}),
                (2, MAP {'b': 2, 'a': 1}, MAP {2: 'deux'}),
                (3, NULL, NULL),
                (4, MAP {}::MAP(VARCHAR, INTEGER), MAP {}::MAP(INTEGER, VARCHAR)),
                (5, MAP {'a': 1, 'b': 2}, MAP {3: NULL}),
                (6, MAP {'c': NULL}, MAP {1: 'uno'})
            ) v(id, m, n)) TO '{{dir}}/maps.parquet' (FORMAT parquet);
            CREATE TABLE structs(id INTEGER, s STRUCT(a INTEGER, "B" VARCHAR, n STRUCT(c DECIMAL(7,2), d DATE)), items STRUCT(name VARCHAR, price DECIMAL(7,2), qty INTEGER)[], k STRUCT(x INTEGER, y INTEGER));
            INSERT INTO structs VALUES
                (1, {'a': 1, 'B': 'one', 'n': {'c': 1.50, 'd': DATE '2024-02-29'} }, [{'name': 'pen', 'price': 1.25, 'qty': 4}, {'name': 'a pencil of more than twelve bytes', 'price': 0.50, 'qty': 10}], {'x': 1, 'y': 1}),
                (2, NULL, NULL, {'x': 1, 'y': 2}),
                (3, {'a': NULL, 'B': NULL, 'n': NULL}, [], NULL),
                (4, {'a': 4, 'B': 'a much longer text than twelve bytes', 'n': {'c': NULL, 'd': NULL} }, [{'name': NULL, 'price': 7.00, 'qty': NULL}], {'x': 1, 'y': 1}),
                (5, {'a': 1, 'B': 'one', 'n': {'c': 1.50, 'd': DATE '2024-02-29'} }, [{'name': 'pen', 'price': 1.25, 'qty': 1}, NULL], {'x': 2, 'y': 0});
            COPY structs TO '{{dir}}/structs.parquet' (FORMAT parquet);
            """;
        command.ExecuteNonQuery();
    }

    /// The query on DuckDB, a view over each Parquet file of the directory, with LINQ's NULL order.
    internal static List<object?[]> DuckDbRows(string dataDir, string text, string zone = "UTC")
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using (var setup = connection.CreateCommand())
        {
            var views = Directory.GetFiles(dataDir, "*.parquet")
                .Select(path => $"CREATE VIEW {Path.GetFileNameWithoutExtension(path)} AS SELECT * FROM read_parquet('{path}');");
            setup.CommandText = $"SET lambda_syntax = 'ENABLE_SINGLE_ARROW'; SET TimeZone = '{zone}'; SET default_null_order = 'nulls_first_on_asc_last_on_desc';" + string.Concat(views);
            setup.ExecuteNonQuery();
        }
        using var command = connection.CreateCommand();
        command.CommandText = text;
        using var reader = command.ExecuteReader();
        var rows = new List<object?[]>();
        while (reader.Read())
        {
            var row = new object?[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++) row[i] = reader.IsDBNull(i) ? null : Value(reader, i);
            rows.Add(row);
        }
        return rows;
    }

    /// A column's value; a list of values with a null item is asked for as a list of nullable ones (the reader's own
    /// list type has no null item).
    static object Value(DuckDBDataReader reader, int column)
    {
        try
        {
            return reader.GetValue(column);
        }
        catch (Exception e) when (e is InvalidCastException or ArgumentNullException)
        {
            // (The reader names the column's type "List": the item types are tried in turn. It rounds floating items asked for as whole ones: those with places are looked for first.)
            if (Items<double>(reader, column) is List<double?> floating && floating.Any(static v => v is { } x && x != Math.Floor(x))) return Items<decimal>(reader, column) ?? floating;
            return Items<int>(reader, column) ?? Items<long>(reader, column) ?? Items<decimal>(reader, column) ?? Items<float>(reader, column) ?? Items<double>(reader, column)
                ?? Items<bool>(reader, column) ?? Items<DateOnly>(reader, column)
                ?? Lists<int>(reader, column) ?? Lists<long>(reader, column) ?? Lists<decimal>(reader, column)
                ?? Read<List<List<List<int?>?>?>>(reader, column) ?? throw new InvalidOperationException("A list with a null item of a type not read here: add it", e);
        }

        static object? Items<T>(DuckDBDataReader reader, int column) where T : struct => Read<List<T?>>(reader, column);

        static object? Lists<T>(DuckDBDataReader reader, int column) where T : struct => Read<List<List<T?>?>>(reader, column);

        static object? Read<T>(DuckDBDataReader reader, int column) where T : class
        {
            try
            {
                return reader.GetFieldValue<T>(column);
            }
            catch (Exception e) when (e is InvalidCastException or ArgumentException or InvalidOperationException or NotSupportedException)
            {
                return null;
            }
        }
    }

    internal static List<object?[]> Sorted(List<object?[]> rows) =>
        [.. rows.OrderBy(r => string.Join("\u0001", r.Select(v => v is null ? "\u0000" : Convert.ToString(v, CultureInfo.InvariantCulture))), StringComparer.Ordinal)];

    /// The first difference, or null when the rows are the same.
    internal static string? Difference(List<object?[]> expected, List<object?[]> actual)
    {
        for (var i = 0; i < Math.Min(expected.Count, actual.Count); i++)
        {
            if (expected[i].Length != actual[i].Length) return $"{expected[i].Length} columns expected, {actual[i].Length} given";
            for (var c = 0; c < expected[i].Length; c++)
                if (!Same(expected[i][c], actual[i][c]))
                    return $"row {i}, column {c}: expected {Show(expected[i][c])}, got {Show(actual[i][c])}";
        }
        return expected.Count == actual.Count ? null : "row count";
    }

    static string Show(object? v) => v switch
    {
        null => "NULL",
        string s => $"{s} (String)",
        System.Collections.IEnumerable items => $"[{string.Join(", ", items.Cast<object?>().Select(Show))}]",
        _ => $"{Convert.ToString(v, CultureInfo.InvariantCulture)} ({v.GetType().Name})",
    };

    static bool Same(object? e, object? a)
    {
        if (e is null || a is null) return e is null && a is null;
        // Structs: field by field, in order.
        if (e is Dictionary<string, object?> fields) return Same(fields.Values.ToArray(), a is Dictionary<string, object?> given ? given.Values.ToArray() : a);
        // An entry of a map, as the list of its key and its value.
        (e, a) = (Entry(e), Entry(a));
        // Lists: item by item.
        if (e is not string && a is not string && e is System.Collections.IEnumerable expected && a is System.Collections.IEnumerable actual)
        {
            object?[] x = [.. expected.Cast<object?>()], y = [.. actual.Cast<object?>()];
            return x.Length == y.Length && x.Zip(y).All(pair => Same(pair.First, pair.Second));
        }
        if (e is double or float || a is double or float)
        {
            var x = Convert.ToDouble(e, CultureInfo.InvariantCulture);
            var y = Convert.ToDouble(a, CultureInfo.InvariantCulture);
            if (double.IsNaN(x) || double.IsNaN(y)) return double.IsNaN(x) && double.IsNaN(y);
            // An infinity is itself alone: no difference from it is small.
            if (double.IsInfinity(x) || double.IsInfinity(y)) return x == y;
            // A decimal against a double: within one unit of the decimal's last digit.
            var unit = (e, a) switch
            {
                (decimal d, _) => (double)Unit(d),
                (_, decimal d) => (double)Unit(d),
                _ => 0.0,
            };
            // (A FLOAT has 7 digits, and a sum of them is added in the engine's own order.)
            return Math.Abs(x - y) <= unit + (e is float || a is float ? 1e-6 : 1e-9) * Math.Max(1.0, Math.Max(Math.Abs(x), Math.Abs(y)));
        }
        if (IsExact(e) && IsExact(a)) return ToDecimal(e) == ToDecimal(a);
        return Equals(Normalize(e), Normalize(a));
    }

    static object Entry(object v) => v.GetType() is { IsGenericType: true } type && type.GetGenericTypeDefinition() == typeof(KeyValuePair<,>)
        ? (object?[])[type.GetProperty("Key")!.GetValue(v), type.GetProperty("Value")!.GetValue(v)] : v;

    static decimal ToDecimal(object v) => v switch
    {
        System.Numerics.BigInteger b => (decimal)b,
        Int128 i => (decimal)i,
        UInt128 u => (decimal)u,
        _ => Convert.ToDecimal(v, CultureInfo.InvariantCulture),
    };

    static decimal Unit(decimal d) => 1m / (decimal)Math.Pow(10, (decimal.GetBits(d)[3] >> 16) & 0x7F);

    static bool IsExact(object v) => v is sbyte or short or int or long or byte or ushort or uint or ulong or decimal or System.Numerics.BigInteger or Int128 or UInt128;

    static object Normalize(object v) => v switch
    {
        DateTime d when d.TimeOfDay == TimeSpan.Zero => DateOnly.FromDateTime(d),
        _ => v,
    };
}
