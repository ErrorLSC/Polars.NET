using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>SQL's functions of maps and structs, those that give rows, and those that read files as they are, each with the answer DuckDB gives.</summary>
public sealed class SqlNestedFunctionTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-content").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    [Theory]
    [InlineData("SELECT map_concat(map([3, 1], ['a', 'b']), map([2, 3], ['c', 'd'])), map_concat(NULL, map([1], [2])), map_concat(NULL::MAP(INT, INT), NULL::MAP(INT, INT))", "{3=d, 1=b, 2=c}|{1=2}|NULL")]
    [InlineData("SELECT map_contains_entry(m, 1, 'a'), map_contains_entry(m, 2, NULL), map_contains_entry(m, 3, NULL), map_contains_entry(m, NULL, 'a') FROM (VALUES (map([1, 2], ['a', NULL])), (NULL)) t(m)", "true|true|false|false/NULL|NULL|NULL|NULL")]
    [InlineData("SELECT map_contains_value(map([1, 2], ['a', NULL]), 'a'), map_contains_value(map([1], ['a']), 'z'), map_contains_value(map([1], ['a']), NULL)", "true|false|NULL")]
    [InlineData("SELECT map_extract(map([1, 2], ['a', NULL]), 1), map_extract(map([1, 2], ['a', NULL]), 2), map_extract(map([1], ['a']), 3), map_extract(map([1], ['a']), NULL), map_extract_value(map([1], ['a']), 1)", "[a]|[NULL]|[]|[]|a")]
    [InlineData("SELECT struct_concat(s, {'c': 3}) FROM (VALUES ({'a': 1, 'b': 2}), (NULL)) t(s)", "[1, 2, 3]/[NULL, NULL, 3]")]
    [InlineData("SELECT struct_keys(struct_update({'a': 1, 'b': 2}, A := 'x', c := 3)), struct_update({'a': 1, 'b': 2}, A := 'x', c := 3), struct_update(NULL::STRUCT(a INT, b INT), a := 2)", "[A, b, c]|[x, 2, 3]|[2, NULL]")]
    [InlineData("SELECT struct_extract_at({'a': 1, 'b': 2}, 2), struct_keys({'a': 1, 'B': 2}), struct_keys(NULL::STRUCT(a INT)), struct_values({'a': 1, 'b': 2})[2], unpivot_list(4, 5)", "2|[a, B]|NULL|2|[4, 5]")]
    [InlineData("SELECT repeat([1, NULL], 2), repeat([1], -1), repeat([]::INT[], 3), repeat([1], NULL), repeat(NULL::INT[], 2)", "[1, NULL, 1, NULL]|[]|[]|NULL|NULL")]
    [InlineData("SELECT unnest(s), 7 FROM (VALUES ({'a': 1, 'b': {'c': 2}}), (NULL)) t(s)", "1|[2]|7/NULL|NULL|7")]
    [InlineData("SELECT unnest([{'a': 1, 'b': {'c': 2}}, NULL], recursive := true)", "1|2/NULL|NULL")]
    [InlineData("SELECT unnest([[[1, 2], [3]], NULL, [[4]]], max_depth := 2)", "[1, 2]/[3]/[4]")]
    [InlineData("SELECT unnest([[1, 2], [], [3]], recursive := true) + 1", "2/3/4")]
    [InlineData("SELECT a + b FROM (SELECT unnest({'a': 1, 'b': 2}))", "3")]
    [InlineData("SELECT regexp_split_to_table('a b  c', '\\s')", "a/b//c")]
    [InlineData("SELECT * FROM repeat(1 + 1, 2), repeat_row('x', NULL, num_rows := 1)", "2|x|NULL/2|x|NULL")]
    [InlineData("SELECT count(DISTINCT x), count(*) FROM repeat(random(), 5) r(x)", "1|5")]
    // error fails a row it is reached on, not one that CASE, OR or a filter keeps from it.
    [InlineData("SELECT CASE WHEN i < 3 THEN i ELSE error('never') END FROM range(2) r(i) WHERE i < 5 OR error('never')", "0/1")]
    [InlineData("SELECT CASE WHEN i > 5 THEN error('x') ELSE [i] END, CASE WHEN i > 5 THEN error('x') ELSE {'a': i} END FROM range(1) r(i)", "[0]|[0]")]
    [InlineData("SELECT error('x') FROM range(3) r(i) WHERE i > 5", "")]
    [InlineData("SELECT error(NULL), assert_true(1 = 1), assert_true(true, NULL), coalesce(1, error('x'))", "NULL|NULL|NULL|1")]
    public void AFunction_AnswersAsDuckDB(string sql, string answer) => Assert.Equal(answer, SqlAnswers.Of(sql));

    [Theory]
    [InlineData("SELECT CASE WHEN i = 0 THEN 1 ELSE error('bad ' || i) END FROM range(2) r(i)", "bad 1")]
    [InlineData("SELECT i FROM range(2) r(i) WHERE error('now')", "now")]
    [InlineData("SELECT error('x')::INT", "x")]
    [InlineData("SELECT assert_true(i < 3, 'row ' || i) FROM range(5) r(i)", "Assertion: row 3")]
    [InlineData("SELECT assert_true(NULL)", "Assertion failed")]
    [InlineData("SELECT * FROM repeat(1, 1 - 2)", "is 0 or more")]
    public void ARowThatIsReached_FailsTheQuery(string sql, string told) => Assert.Contains(told, Assert.Throws<InvalidOperationException>(() => SqlAnswers.Of(sql)).Message);

    [Theory]
    [InlineData("SELECT struct_concat({'a': 1}, {'A': 2})", "a field A")]
    [InlineData("SELECT struct_values({'a': 1, 'b': 'x'})", "read the fields")]
    [InlineData("SELECT struct_contains({'a': 1}, 1)", "list_contains")]
    [InlineData("SELECT unnest({'a': 1}) + 1", "stands by itself")]
    [InlineData("SELECT unnest([[1]], recursive := true), unnest([1])", "cannot lie beside another")]
    [InlineData("SELECT * FROM summary('t')", "summary() is not supported")]
    public void WhatIsNotDone_IsRefusedByName(string sql, string told) => Assert.Contains(told, Assert.Throws<SqlException>(() => SqlAnswers.Of(sql)).Message);

    /// <summary>An option and what a form of its own holds are written back into a view's text, and read again.</summary>
    [Fact]
    public void AView_KeepsTheForms()
    {
        using SqlCatalog catalog = new();
        catalog.Execute("CREATE VIEW v AS SELECT unnest([struct_update({'a': i}, b := 2)], max_depth := 2) FROM range(2) r(i), repeat(0, 1)");
        Assert.Equal([(0L, 2), (1L, 2)], catalog.Query("SELECT a, b FROM v ORDER BY a").ToList<(long, int)>());
    }

    private string At(string name) => Path.Combine(_directory, name).Replace('\\', '/');

    private List<T> Read<T>(string sql, bool mayRead = true)
    {
        using SqlCatalog catalog = new() { AllowFileReads = mayRead };
        return catalog.Query(sql.Replace("~", _directory.Replace('\\', '/'))).ToList<T>();
    }

    /// <summary>A path's file, a pattern's, those of a list; empty files too, and no row where there is none. A run sees the files there are then.</summary>
    [Fact]
    public void Files_AreRowsOfTheirContents()
    {
        File.WriteAllText(At("a.txt"), "hé\nx");
        File.WriteAllText(At("b.txt"), "");
        File.WriteAllBytes(At("c.bin"), [0xFF, 0xFE]);
        Assert.Equal([At("a.txt"), At("b.txt"), At("c.bin")], Read<string>("FROM glob('~/*')"));
        Assert.Empty(Read<string>("FROM glob(['~/none', '~/no*'])"));
        Assert.Equal([("hé\nx", 5L, true), ("", 0L, true)], Read<(string, long, bool)>("SELECT content, size, last_modified BETWEEN '2020-01-01' AND now() + INTERVAL 1 DAY FROM read_text('~/*.txt')"));
        Assert.Equal([("FFFE", 2L)], Read<(string, long)>("SELECT hex(content), size FROM read_blob('~/c.bin')"));
        Assert.Contains("read_blob", Assert.Throws<InvalidDataException>(() => Read<string>("SELECT content FROM read_text('~/c.bin')")).Message);
        Assert.Contains("AllowFileReads = true", Assert.Throws<SqlException>(() => Read<string>("FROM glob('~/*')", mayRead: false)).Message);

        using SqlCatalog catalog = new() { AllowFileReads = true };
        Query count = catalog.Query("SELECT count(*) FROM read_text(@path)", ("path", At("*.txt")));
        Assert.Equal([2L], count.ToList<long>());
        File.Delete(At("b.txt"));
        Assert.Equal([1L], count.ToList<long>());
    }

    [Theory]
    [InlineData("""{"a":1} {"a": 2}""", "", """{"a":1}/{"a": 2}""")]
    [InlineData("""[{"a":1}, [2, "é"]]""", "", """{"a":1}/[2, "é"]""")]
    [InlineData("[1]\n[2]\n", "", "[1]/[2]")]
    [InlineData("[1, 2]", ", format := 'unstructured'", "[1, 2]")]
    [InlineData("1\n\nbad\n3", ", format := 'nd', ignore_errors := true", "1/NULL/3")]
    [InlineData("[]", "", "")]
    public void JsonValues_AreRows_AsTheyAreWritten(string text, string options, string answer)
    {
        File.WriteAllText(At("a.json"), text);
        Assert.Equal(answer, string.Join('/', Read<string?>($"SELECT json FROM read_json_objects('~/a.json'{options})").Select(static t => t ?? "NULL")));
        Assert.All(Read<string>($"SELECT typeof(json) FROM read_json_objects('~/a.json'{options})"), static t => Assert.Equal("JSON", t));
    }

    [Theory]
    [InlineData("""{"a":1} x""", "", "byte 8")]
    [InlineData("[1] 2", "", "behind the array")]
    [InlineData("1 2", ", format := 'nd'", "more behind the value")]
    public void WhatIsNoJson_FailsTheRead(string text, string options, string told)
    {
        File.WriteAllText(At("a.json"), text);
        Assert.Contains(told, Assert.Throws<Kaminari.Seseragi.Files.Json.JsonFormatException>(() => Read<string>($"FROM read_json_objects('~/a.json'{options})")).Message);
    }
}
