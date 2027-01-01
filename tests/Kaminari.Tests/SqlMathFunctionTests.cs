using Kaminari.Samidare.Sql;

namespace Kaminari.Tests;

/// <summary>SQL's functions of numbers, each with DuckDB's answer.</summary>
public sealed class SqlMathFunctionTests
{
    [Theory]
    [InlineData("asinh(-0.0::DOUBLE), acosh(1), acosh(0.5), atanh(-1)", "-0|0|NaN|-Infinity")]
    [InlineData("gamma(5), round(gamma(-0.5), 12), gamma(0), gamma(-1), gamma(172)", "24|-3.544907701811|Infinity|NaN|Infinity")]
    [InlineData("lgamma(1), lgamma(2), lgamma(0), lgamma(-1), lgamma(1e-20)", "0|0|Infinity|Infinity|46.051701859880914")]
    [InlineData("even(2.1), even(-0.1), even(-0.0::DOUBLE), even(4)", "4|-2|-0|4")]
    [InlineData("fdiv(-7, 2), fdiv(7, 0), fdiv(7::FLOAT, 2.5)", "-4|Infinity|2")]
    [InlineData("fmod(-10, 3), fmod(10, -3), fmod(6, -3), fmod(10, 0), fmod(-10, 'inf'::DOUBLE)", "2|-2|0|NaN|Infinity")]
    [InlineData("nextafter(1, 2), nextafter(1::FLOAT, 2), nextafter(0.0::DOUBLE, -1), nextafter(1, 1)", "1.0000000000000002|1.0000001|-5E-324|1")]
    [InlineData("signbit(-0.0::DOUBLE), signbit(-0.0), signbit(-1)", "true|false|true")]
    [InlineData("round_even(24.5, 0), round_even(2.345, 2), round_even(0.125::DOUBLE, 2), roundbankers(3.5, 0)", "24.0|2.340|0.12|4.0")]
    [InlineData("round_even(25, -1), round_even(35, -1), round_even(-35, -1), round_even(-26, -1), round_even(12450.0, -2), round_even(25::DOUBLE, -1)", "20|40|-40|-30|12400|20")]
    [InlineData("gcd(0, 0), gcd(-4, 6), greatest_common_divisor(-9223372036854775807 - 1, 6)", "0|2|2")]
    [InlineData("lcm(-4, 6), lcm(0, 5), least_common_multiple(9223372036854775807, 1)", "12|0|9223372036854775807")]
    [InlineData("factorial(0), factorial(33)::VARCHAR", "1|8683317618811886495518194401280000000")]
    [InlineData("binom(5, 2), binom(5, 6), binom(130, 65)::VARCHAR", "10|0|95067625827960698145584333020095113100")]
    [InlineData("to_base(42, 16, 5), to_base(0, 2), to_base(35, 36)", "0002A|0|Z")]
    [InlineData("bin(42), bin((-1)::TINYINT) = repeat('1', 64), to_binary('Aa'), bin(unhex('05')), bin(0)", "101010|true|0100000101100001|00000101|0")]
    [InlineData("bar(5, 0, 20, 10), bar(7.3, 0, 20, 10), bar(20, 0, 20, 2.5), bar(-1, 0, 20, 2), length(bar(5, 0, 20))", "██▌       |███▋      |██▌|  |80")]
    [InlineData("equi_width_bins(0, 10, 3, false), equi_width_bins(0, 1734, 10, true), equi_width_bins(-29, -28, 5, true), equi_width_bins(0, 1, 2000, true)", "[3, 6, 10]|[200, 400, 600, 800, 1000, 1200, 1400, 1600, 1800]|[-28, -27]|[0, 1]")]
    [InlineData("equi_width_bins(0.1::DOUBLE, 9.7::DOUBLE, 5, true), equi_width_bins(0, 1::DOUBLE, 2, false)", "[2, 4, 6, 8, 10]|[0.5, 1]")]
    [InlineData("equi_width_bins(DATE '2024-01-01', DATE '2024-12-31', 4, false)", "[2024-04-01, 2024-07-01, 2024-09-30, 2024-12-31]")]
    public void AnswerAsDuckDb(string calls, string answer) => Assert.Equal(answer, SqlAnswers.Of($"SELECT {calls}"));

    /// <summary>A NULL among the arguments of a row makes that row NULL and no other.</summary>
    [Fact]
    public void AreNull_WhereAnArgumentIs() => Assert.Equal(
        "6|120|3|21|00011|11|█▏  |[1, 3]/NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL/120|252|1|35|00101|101|██  |[2, 5]",
        SqlAnswers.Of("SELECT factorial(x), binom(10, x), gcd(x, 12), lcm(x, 7), to_base(x, 2, 5), bin(x), bar(x, 0, 10, 4), equi_width_bins(0, x, 2, false) FROM (VALUES (3), (NULL), (5)) t(x)"));

    [Theory]
    [InlineData("factorial(34)", "factorial(34): a whole number has one from 0 on")]
    [InlineData("binom(5, -1)", "binom(5, -1) is not defined below 0")]
    [InlineData("lcm(9223372036854775807, 2)", "lcm(9223372036854775807, 2) is beyond a BIGINT")]
    [InlineData("gcd(-9223372036854775807 - 1, 0)", "gcd(-9223372036854775808, 0) is beyond a BIGINT")]
    [InlineData("to_base(42, 37)", "to_base(42, 37, 0) takes")]
    [InlineData("bar(1, 0, 2, 1001)", "the width is from 1 to 1000 characters")]
    [InlineData("equi_width_bins(6, 5, 3, true)", "equi_width_bins(6, 5, 3): ")]
    public void WithoutAValue_FailTheQuery(string call, string message) => Assert.Contains(message, Assert.Throws<InvalidOperationException>(() => SqlAnswers.Of($"SELECT {call}")).Message);

    [Fact]
    public void NiceBinsOfDates_AreRefused() =>
        Assert.Contains("no nice bins of dates", Assert.Throws<SqlException>(() => SqlAnswers.Of("SELECT equi_width_bins(DATE '2024-01-01', DATE '2024-12-31', 4, true)")).Message);
}
