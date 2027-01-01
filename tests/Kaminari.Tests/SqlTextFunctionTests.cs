using Kaminari.Samidare.Sql;

namespace Kaminari.Tests;

/// <summary>SQL's functions of texts, bytes, paths and UUIDs: the answers are DuckDB's.</summary>
public class SqlTextFunctionTests
{
    [Theory]
    [InlineData("SELECT damerau_levenshtein('ca', 'abc'), damerau_levenshtein('duckdb', 'udckbd'), damerau_levenshtein('é', 'e'), damerau_levenshtein('', 'ab')", "2|2|1|2")]
    [InlineData("SELECT hamming('duck', 'luck'), mismatches('éa', 'èa'), hamming('a', NULL)", "1|1|NULL")]
    [InlineData("SELECT jaccard('duck', 'luck'), jaccard('aab', 'ab'), jaccard('é', 'è')", "0.6|1|0")]
    [InlineData("SELECT jaro_similarity('martha', 'marhta'), jaro_similarity('', ''), jaro_similarity('duck', 'duckdb', 0.95)", "0.9444444444444445|0|0")]
    [InlineData("SELECT jaro_winkler_similarity('duck', 'duckdb'), jaro_winkler_similarity('duck', 'duckdb', 0.9), jaro_winkler_similarity('ab', 'ac')", "0.9333333333333333|0.9333333333333333|0.6666666666666666")]
    [InlineData("SELECT length_grapheme('🤦🏼‍♂️🤦🏽‍♀️'), left_grapheme('👍🏽ab', 1), left_grapheme('👍🏽ab', -1), right_grapheme('a👍🏽', 1)", "2|👍🏽|👍🏽a|👍🏽")]
    [InlineData("SELECT substring_grapheme('🦆👍🏽a🦆', 2, 2), substring_grapheme('🦆👍🏽a🦆', -2), substring_grapheme('ab', 0, 2)", "👍🏽a|a🦆|a")]
    [InlineData("SELECT strip_accents('mühleisen ÀÉ ß ø'), strip_accents('が각' || chr(4352) || chr(769) || chr(4449)), strip_accents('e' || chr(769))", "muhleisen AE ß ø|か각가|e")]
    [InlineData("SELECT overlay('hello' PLACING 'xyz' FROM 2 FOR 1), overlay('hello', 'é', 2), overlay('hello', 'xyz', -1), overlay('hello', 'xyz', 9), overlay('hello', 'xyz', 3, -1)", "hxyzllo|héllo|xyzello|helloxyz|hexyz")]
    [InlineData("SELECT url_encode('é /-_.~+'), url_decode('a+b%20%c3%a9%4'), url_decode(NULL)", "%C3%A9%20%2F-_.~%2B|a+b é%4|NULL")]
    [InlineData("SELECT from_binary('101100001'), unbin('')", "0161|")]
    [InlineData("SELECT md5_number_lower('abc'), md5_number_upper('abc')", "8250560606382298838|12704604231530709392")]
    [InlineData("SELECT format_bytes(16000), format_bytes(1), format_bytes(1048575), pg_size_pretty((-9223372036854775808)::BIGINT)", "15.6 KiB|1 byte|1023.9 KiB|-8192.0 PiB")]
    [InlineData("SELECT parse_formatted_bytes('16 KiB'), parse_formatted_bytes(' 1.5kb'), parse_formatted_bytes('18446744073709551615 bytes')", "16384|1500|18446744073709551615")]
    [InlineData(@"SELECT parse_path('/a//b\c.d'), parse_path('/a\b', 'forward_slash'), parse_path('')", @"[/, a, b, c.d]|[/, a\b]|[]")]
    [InlineData(@"SELECT parse_dirname('a/b/c'), parse_dirname('/a'), parse_dirpath('a/b/c'), parse_dirpath('/a\b', 'forward_slash')", "a|/|a/b|")]
    [InlineData("SELECT parse_filename('a/b.c.d'), parse_filename('a/b.c.d', true), parse_filename('a.b/c', true, 'system'), parse_filename('a/b.c', NULL)", "b.c.d|b.c|c|b.c")]
    [InlineData(@"SELECT path_join('a//b', '../c\d/'), path_join('S3://x', '..', 'b'), path_join('/a', '/a/b'), path_join('a', '..'), path_join('a', '../../b')", "a/c/d/|s3://x/b|/a/b|.|../b")]
    [InlineData("SELECT uuid_extract_version('019482e4-1441-7aad-8127-eec99573b0a0'), strftime(uuid_extract_timestamp('019482e4-1441-7aad-8127-eec99573b0a0'), '%Y-%m-%d %H:%M:%S.%f')", "7|2025-01-20 08:46:13.057000")]
    public void AFunction_AnswersAsDuckDB(string sql, string answer) => Assert.Equal(answer, SqlAnswers.Of(sql));

    /// <summary>What the functions cannot take fails the query where it is reached alone, and says what it was.</summary>
    [Theory]
    [InlineData("hamming(x, 'abc')", "hamming('ab', 'abc'): the texts must have the same number of characters")]
    [InlineData("jaccard(x, '')", "jaccard('ab', ''): neither text may be empty")]
    [InlineData("url_decode(x || '%FF')", "url_decode('ab%FF'): the bytes it stands for are no text")]
    [InlineData("from_binary(x)", "from_binary('ab'): the text is not made of the binary digits")]
    [InlineData("parse_formatted_bytes(x)", "parse_formatted_bytes('ab'): the text is no number of bytes")]
    [InlineData("path_join(x, '/c')", "path_join('ab', '/c'): a path from a root of its own")]
    [InlineData("uuid_extract_timestamp('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')", "uuid_extract_timestamp('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'): only a UUID of version 7 holds a time")]
    public void WhatIsNotTaken_Fails(string value, string message)
    {
        Assert.StartsWith(message, Assert.Throws<InvalidOperationException>(() => SqlAnswers.Of($"SELECT {value} FROM (VALUES ('ab')) t(x)")).Message);
        Assert.Equal("NULL", SqlAnswers.Of($"SELECT CASE WHEN x = 'b' THEN {value} END FROM (VALUES ('ab')) t(x)"));
    }

    [Theory]
    [InlineData("md5_number('a')", "md5_number_lower(x)")]
    [InlineData("parse_path('a/b', '/')", "'/' is no separator of parse_path()")]
    public void WhatIsRefused_SaysWhatToWrite(string value, string message) => Assert.Contains(message, Assert.ThrowsAny<SqlException>(() => SqlAnswers.Of($"SELECT {value}")).ToString());

    /// <summary>A UUID of version 7 is another one for each row and place, and greater than the one before.</summary>
    [Fact]
    public void AUuidOfVersion7_Ascends()
    {
        string[] uuids = [.. SqlAnswers.Of("SELECT uuidv7(), uuidv7() FROM range(3)").Split('/')];
        Assert.Equal(6, uuids.SelectMany(static row => row.Split('|')).Distinct().Count());
        for (int column = 0; column < 2; column++)
        {
            string[] made = [.. uuids.Select(row => row.Split('|')[column])];
            Assert.Equal(made.Order(StringComparer.Ordinal), made);
        }
        Assert.Equal("true|7", SqlAnswers.Of("SELECT abs(epoch(uuid_extract_timestamp(u)) - epoch(now())) < 60, uuid_extract_version(u) FROM (SELECT uuidv7() u)"));
    }
}
