using Kaminari.Samidare.Sql;

namespace Kaminari.Tests;

/// <summary>SQL's functions of lists, each with the answer DuckDB gives.</summary>
public sealed class SqlListFunctionTests
{
    [Theory]
    [InlineData("SELECT array_pop_back([1, NULL, 3]), array_pop_front([1, NULL, 3]), array_pop_back([]::INT[])", "[1, NULL]|[NULL, 3]|[]")]
    [InlineData("SELECT list_resize([1, 2, 3], 2, 9), array_resize([1, NULL], 4, 0), list_resize([1], 3), list_resize(NULL::INT[], 2), list_resize([1], NULL)", "[1, 2]|[1, NULL, 0, 0]|[1, NULL, NULL]|NULL|[]")]
    [InlineData("SELECT list_select([10, 20, 30], [3, 1, 1, 0, -1, 4]), array_select(['a', NULL], [2, 1]), list_select([1], NULL)", "[30, 10, 10, NULL, NULL, NULL]|[NULL, a]|NULL")]
    [InlineData("SELECT list_where([10, 20, 30], [true, false, true]), array_where([10, 20], [true]), list_where([10], [false, true])", "[10, 30]|[10]|[NULL]")]
    [InlineData("SELECT list_grade_up([3, 6, 1, 3]), array_grade_up([3, 6, 3], 'DESC'), grade_up([NULL, 2, 1], 'ASC', 'NULLS LAST'), grade_up([1, NULL, 2, NULL], 'DESC', 'NULLS FIRST')", "[3, 1, 4, 2]|[2, 1, 3]|[3, 2, 1]|[2, 4, 3, 1]")]
    [InlineData("SELECT array_cross_product([1, 2, 3]::FLOAT[3], [2, 3, 5]::FLOAT[3]), array_cross_product([1, 2, 3], NULL::DOUBLE[3])", "[1, 1, -1]|NULL")]
    [InlineData("SELECT unnest([7, 8]), generate_subscripts([7, 8], 1)", "7|1/8|2")]
    [InlineData("SELECT list_unique([1, 1, NULL, 5]), array_unique([[1], [1], NULL]), list_approx_count_distinct([1, 1, NULL]), list_count([1, NULL]), list_count([]::INT[])", "2|1|1|1|0")]
    [InlineData("SELECT list_first([NULL, 2]), list_last([1, NULL]), list_any_value([NULL, 2, 3]), list_last([[1], [2, 3]]), list_first([]::INT[])", "NULL|NULL|2|[2, 3]|NULL")]
    [InlineData("SELECT list_bit_and([7, 3, NULL]), list_bit_or([1, 2]), list_bit_xor([1, 3, 1]), list_bit_or([]::INT[])", "3|3|3|NULL")]
    [InlineData("SELECT list_bool_and([true, NULL]), list_bool_or([false, true]), list_bool_or([NULL]::BOOL[])", "true|true|NULL")]
    [InlineData("SELECT list_median([1, 2, NULL]), list_median([1.5, 2.5]), list_stddev_pop([1, 3]), list_stddev_samp([1]), list_var_pop([1, 3]), list_var_samp([1, 3]), list_median(['nan'::DOUBLE, 1, 3])", "1.5|2|1|NULL|1|2|3")]
    [InlineData("SELECT list_string_agg(['a', NULL, 'b']), list_string_agg([1, 2]), list_string_agg([NULL]::VARCHAR[]), array_to_string_comma_default(['a', 'b'], '-'), array_to_string_comma_default([1, NULL, 2])", "a,b|1,2|NULL|a-b|1,2")]
    [InlineData("SELECT list_aggregate([1, 2, NULL], 'MAX'), list_aggr([1, 2], 'sum'), array_aggr([1, 2], 'avg'), array_aggregate([1, 2, 2], 'mode'), aggregate([1, 2, 3, 10], 'quantile_cont', 0.5)", "2|3|1.5|2|2.5")]
    [InlineData("SELECT list_aggregate([1, 2, 3, 10], 'quantile_disc', 0.5), list_aggregate(['a', 'b'], 'string_agg', '|'), list_aggregate([]::INT[], 'list'), list_aggregate([true, false], 'count_if'), list_aggregate(NULL, 'min')", "2|a|b|NULL|1|NULL")]
    [InlineData("SELECT list_product([2, NULL, 3]), list_sem([1, 3]), list_mad([1, 2, 9]), list_entropy([1, 1, 2, 2]), list_entropy([]::INT[]), list_kurtosis([1, 2]), list_skewness([1, 1]), list_kurtosis_pop([1, 3])", "6|0.7071067811865475|1|1|0|NULL|NULL|-2")]
    [InlineData("SELECT list_histogram(l), list_aggregate(l, 'fsum') FROM (VALUES ([2, 1, 2, NULL]), (NULL), ([NULL]::INT[])) t(l)", "{1=1, 2=2}|5/NULL|NULL/NULL|NULL")]
    // Inside a function of another list's items each reads its own.
    [InlineData("SELECT list_transform([[1, 2], [3, 4]], x -> list_select(x, [2])), list_transform([[1], [2]], x -> list_resize(x, 2, x[1])), list_transform([[1, 2], [3, 4]], x -> list_bit_or(x))", "[[2], [4]]|[[1, 1], [2, 2]]|[3, 7]")]
    // Of each row its own; a row a CASE keeps out does not fail.
    [InlineData("SELECT list_select(l, n), CASE WHEN k >= 0 THEN list_resize(l, k) END FROM (VALUES ([1, 2], [2], -1), (NULL, [1], 1), (['5']::INT[], NULL, 2), ([7], [1, 1], 0)) t(l, n, k)", "[2]|NULL/NULL|NULL/NULL|[5, NULL]/[7, 7]|[]")]
    public void AFunctionOfLists_AnswersAsDuckDB(string sql, string answer) => Assert.Equal(answer, SqlAnswers.Of(sql));

    [Theory]
    [InlineData("SELECT list_aggregate([1], 'nosuch')", "knows no aggregate 'nosuch'")]
    [InlineData("SELECT list_aggregate([1], 'corr')", "more than one value of a row")]
    [InlineData("SELECT list_resize([1], -1)", "0 or more")]
    [InlineData("SELECT 1 WHERE generate_subscripts([1], 1) = 1", "not allowed in WHERE")]
    [InlineData("SELECT generate_subscripts(unnest([[1]]), 1)", "over UNNEST")]
    public void WhatHasNoAnswer_IsRefusedByName(string sql, string reason) => Assert.Contains(reason, Assert.Throws<SqlException>(() => SqlAnswers.Of(sql)).Message);

    [Theory]
    [InlineData("SELECT array_cross_product([1, NULL, 3]::DOUBLE[3], [2, 3, 4]::DOUBLE[3])", "one of them is NULL")]
    [InlineData("SELECT list_resize([1], n) FROM (VALUES (-1)) t(n)", "a size below 0")]
    public void ARowWithoutAnAnswer_FailsByName(string sql, string reason) => Assert.Contains(reason, Assert.ThrowsAny<Exception>(() => SqlAnswers.Of(sql)).Message);
}
