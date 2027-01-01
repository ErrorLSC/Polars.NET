namespace Kaminari.Tests;

/// <summary>SQL's functions that make JSON and change it, its casts to and from values of other types, and the rows it is taken apart into. Answers as DuckDB 2.0.1 gives them.</summary>
public class SqlJsonFunctionTests
{
    [Theory]
    // Values of each type.
    [InlineData("SELECT to_json(1.50), to_json(3::DECIMAL(9,0)), to_json(1.50::DECIMAL(18,2)), to_json(1e21::DOUBLE), to_json(1e-7::DOUBLE), to_json(100::DOUBLE), to_json(0.1::REAL), to_json(true)", "1.5|3.0|1.50|1e21|1e-7|100.0|0.10000000149011612|true")]
    [InlineData("SELECT to_json(DATE '2024-01-05'), to_json(TIMESTAMP '2024-01-05 01:02:03.5'), to_json(TIME '01:02:03'), to_json('a7b0c3e4-1111-4222-8333-444455556666'::UUID)", """
        "2024-01-05"|"2024-01-05 01:02:03.5"|"01:02:03"|"a7b0c3e4-1111-4222-8333-444455556666"
        """)]
    [InlineData("""SELECT to_json('a"b\c/é' || chr(10) || chr(31)), to_json(encode('é"a'))""", """
        "a\"b\\c/é\n\u001F"|"\\xC3\\xA9\\x22a"
        """)]
    [InlineData("SELECT to_json([1, NULL]), to_json({'a': 1, 'b': {'c': [1.5]}}), to_json(MAP {1.50: 'x'}), to_json([1, 2]::INTEGER[2]), to_json(NULL), typeof(to_json(1))", """[1,null]|{"a":1,"b":{"c":[1.5]}}|{"1.50":"x"}|[1,2]|NULL|JSON""")]
    // What is JSON goes in as such, at any depth; a text does not.
    [InlineData("""SELECT to_json('[1]'), to_json({'a': ['[1, 2]'::JSON], 'b': '[1]'}), json_object('a', json_object('b', 1), 'c', NULL), json_array(1, 'a', NULL, '[ ]'::JSON)""", """ "[1]"|{"a":[[1,2]],"b":"[1]"}|{"a":{"b":1},"c":null}|[1,"a",null,[]]""")]
    [InlineData("SELECT json_quote('a'), array_to_json([1]), row_to_json({'a': 1}), json_array(), json_object()", """ "a"|[1]|{"a":1}|[]|{}""")]
    [InlineData("SELECT to_json(t), json_array(t.a, 1) FROM (VALUES (1, 'x'), (NULL, 'y')) t(a, b)", """{"a":1,"b":"x"}|[1,1]/{"a":null,"b":"y"}|[null,1]""")]
    // Casts.
    [InlineData("SELECT 1::JSON, [1, 2]::JSON, {'a': 1}::JSON, TRY_CAST(DATE '2024-01-01' AS JSON)", """1|[1,2]|{"a":1}|"2024-01-01" """)]
    [InlineData("""SELECT '[1, null]'::JSON::INTEGER[], '{"a": [1]}'::JSON::STRUCT(a INTEGER[]), '{"1": {"b": 2}}'::JSON::MAP(INTEGER, STRUCT(b INTEGER)), '[1, 2]'::JSON::INTEGER[2], 'null'::JSON::INTEGER[]""", "[1, NULL]|[[1]]|{1=[2]}|[1, 2]|NULL")]
    [InlineData("""SELECT TRY_CAST('["x", 1]'::JSON AS INTEGER[]), TRY_CAST('1'::JSON AS INTEGER[]), TRY_CAST('{"a": 1, "b": 2}'::JSON AS STRUCT(a INTEGER)), TRY_CAST('{"x": 1}'::JSON AS MAP(INTEGER, INTEGER))""", "[NULL, 1]|NULL|[1]|NULL")]
    [InlineData("""SELECT from_json_strict('{"a": 1, "b": 2}', '{"a": "INTEGER"}'), json_transform_strict('[null]', '["INTEGER"]')""", "[1]|[NULL]")]
    // One form of a text.
    [InlineData("""SELECT json(' { "a" : [ 1 , 2.50, 1e5, "x\u0041\/" ] } '), json('[12345678901234567890123, 1e400, -0, 0e1]')""", """{"a":[1,2.5,100000.0,"xA/"]}|[12345678901234567890123,1e400,0,0.0]""")]
    [InlineData("""SELECT json_pretty('{"a":[1,{}],"b":[]}')""", "{\n    \"a\": [\n        1,\n        {}\n    ],\n    \"b\": []\n}")]
    [InlineData("""SELECT json_normalize('{"é":1,"z\n":2,"z\u0001":3,"z":{"b":1,"a":2}}'), json_strip_nulls('{"a":null,"b":[null,{"c":null}]}')""", """{"z":{"a":2,"b":1},"z\u0001":3,"z\n":2,"é":1}|{"b":[null,{}]}""")]
    [InlineData("""SELECT json_structure('{"a":1,"b":[1,2.5],"c":null,"d":[],"e":{}}'), json_structure('[1,-1]'), json_structure('[{"a":1},{"a":"x","b":true}]')""", """{"a":"UBIGINT","b":["DOUBLE"],"c":"NULL","d":["NULL"],"e":"JSON"}|["HUGEINT"]|[{"a":"JSON","b":"BOOLEAN"}]""")]
    // Two texts.
    [InlineData("""SELECT json_contains('{"a":{"b":1,"c":2}}', '{"b":1}'), json_contains('[1,2,3]', '[3,1]'), json_contains('1', '1.0'), json_contains('[1]', '{}'), json_contains(NULL, '1')""", "true|true|false|false|NULL")]
    [InlineData("""SELECT json_merge_patch('{"a":{"b":1},"c":2,"d":3}', '{"c":null,"a":{"e":null,"f":1}}'), json_merge_patch('{"a":1}', NULL, '{"b":2}'), json_merge_patch('{"a":1}', NULL)""", """{"d":3,"a":{"b":1,"f":1}}|{"b":2}|NULL""")]
    [InlineData("""SELECT json_deep_merge('{"a":1,"b":{"x":1}}', '{"a":null,"b":{"y":2}}', '{"c":3}'), json_deep_merge('{"a":1}', '{"a":{"x":null}}')""", """{"a":1,"b":{"x":1,"y":2},"c":3}|{"a":{"x":null}}""")]
    [InlineData("""SELECT json_merge_patch_diff('{"a":1,"c":2,"b":{"x":1,"y":2}}', '{"d":4,"b":{"x":1,"y":3},"c":2}'), json_merge_patch_diff('{"a":{"x":[1]}}', '{"a":{"x":[1]}}'), json_merge_patch_diff(NULL, '1')""", """{"a":null,"d":4,"b":{"y":3}}|{}|1""")]
    // A value at a path: one that is made, one behind the last item, one that leads through a number.
    [InlineData("""SELECT json_set('{"a":1}', '$.a', '2'), json_set('{"a":1}', '$.b.c[0]', '2'), json_set('[1,2]', '$[#]', '9'), json_set('[1,2]', '$[5]', '9'), json_set('{"a":1}', '$.a.b', '2'), json_set('1', '$', [3])""", """{"a":2}|{"a":1,"b":{"c":[2]}}|[1,2,9]|[1,2]|{"a":1}|[3]""")]
    [InlineData("""SELECT json_insert('{"a":1}', '$.a', '2'), json_insert('[1]', '$[1]', '2'), json_replace('{"a":1}', 'a', '2'), json_replace('{"a":1}', '$.b', '2'), json_set('{"a":1}', '$.a', NULL)""", """{"a":1}|[1,2]|{"a":2}|{"a":1}|NULL""")]
    [InlineData("""SELECT json_remove('{"a":1,"b":2}', '$.a'), json_remove('[1,2,3]', '$[-1]'), json_remove('{"a":1}', '$.b'), json_remove('{"a":1}', '$')""", """{"b":2}|[1,2]|{"a":1}|NULL""")]
    // Groups.
    [InlineData("SELECT json_group_array(x), json_group_array(x) FILTER (WHERE x > 1), json_group_array(DISTINCT x ORDER BY x DESC), json_group_array(x) FILTER (WHERE x > 9) FROM (VALUES (1), (NULL), (2), (1)) t(x)", "[1,null,2,1]|[2]|[2,1,null]|NULL")]
    [InlineData("SELECT json_group_object(k, v), json_group_object(v, k) FILTER (WHERE v = 1), json_group_structure(v), typeof(json_group_object(k, v)) FROM (VALUES ('a', 1), ('b', NULL)) t(k, v)", """{"a":1,"b":null}|{"1":"a"}|"UBIGINT"|JSON""")]
    // Rows.
    [InlineData("""SELECT * FROM json_each('{"a":1,"b c":[1,2],"d":null}')""", """a|1|UBIGINT|1|2|NULL|$.a|$/b c|[1,2]|ARRAY|NULL|4|NULL|$."b c"|$/d|null|NULL|NULL|8|NULL|$.d|$""")]
    [InlineData("""SELECT * FROM json_tree('{"z":0,"a":{"b":["x"]}}', '$.a')""", """NULL|{"b":["x"]}|OBJECT|NULL|4|NULL|$.a|$.a/b|["x"]|ARRAY|NULL|6|4|$.a.b|$.a/0|"x"|VARCHAR|"x"|7|6|$.a.b[0]|$.a.b""")]
    [InlineData("""SELECT t.i, e.key FROM (VALUES (1, '{"a":1}'), (2, '[5]'), (3, NULL), (4, '[]'), (5, '7')) t(i, j) LEFT JOIN json_each(t.j) e ON true ORDER BY t.i""", "1|a/2|0/3|NULL/4|NULL/5|NULL")]
    public void AFunction_AnswersAsDuckDB(string sql, string answer) => Assert.Equal(answer.Trim(), SqlAnswers.Of(sql).Trim());

    /// <summary>Rules of our own: JSON has no NaN; digits a DOUBLE does not hold stay; of members of one name the last counts.</summary>
    [Theory]
    [InlineData("SELECT to_json('nan'::DOUBLE), json('123456789012345678.90')", "null|123456789012345678.90")]
    [InlineData("""SELECT json_set('{"a":1,"b":3,"a":{"x":1}}', '$.a.x', '9'), json_contains('{"a":1,"a":2}', '{"a":2}'), json_merge_patch('1', '{"a":null}')""", """{"a":{"x":9},"b":3}|true|{}""")]
    public void OneOfOurs(string sql, string answer) => Assert.Equal(answer, SqlAnswers.Of(sql));

    /// <summary>A text that is none fails where it is reached alone.</summary>
    [Fact]
    public void ATextThatIsNone_IsGuarded() =>
        Assert.Equal("""{"a":1}|[]/bad|NULL""", SqlAnswers.Of("SELECT CASE WHEN json_valid(x) THEN json_set(x, '$.a', '1')::VARCHAR ELSE 'bad' END, CASE WHEN json_valid(x) THEN json_array()::VARCHAR || json_pretty(json_merge_patch('1', x))[:0] END FROM (VALUES ('{}'), ('x')) t(x)"));

    [Theory]
    [InlineData("SELECT json('x')", "'x' is no JSON")]
    [InlineData("SELECT '1'::JSON::INTEGER[]", "1 is no INTEGER[]")]
    [InlineData("""SELECT '{"a":1,"b":2}'::JSON::STRUCT(a INTEGER)""", "is no STRUCT(a INTEGER)")]
    [InlineData("""SELECT '{"a":1,"a":2}'::JSON::MAP(VARCHAR, INTEGER)""", "each name once")]
    [InlineData("""SELECT from_json_strict('{"b":1}', '{"a":"INTEGER"}')""", "is no STRUCT(a INTEGER)")]
    [InlineData("SELECT to_json(INTERVAL '1 day')", "INTERVAL")]
    [InlineData("SELECT to_json(MAP {[1]: 1})", "map_entries(m)")]
    [InlineData("SELECT json_object(k, 1) FROM (VALUES (NULL::VARCHAR)) t(k)", "NULL as a name")]
    [InlineData("SELECT json_remove('{}', '$.*')", "one value")]
    [InlineData("SELECT json_each('{}')", "FROM")]
    public void WhatCannotBe_SaysSo(string sql, string why) => Assert.Contains(why, Assert.ThrowsAny<Exception>(() => SqlAnswers.Of(sql)).Message);
}
