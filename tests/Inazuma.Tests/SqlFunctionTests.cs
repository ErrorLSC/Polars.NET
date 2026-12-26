using Kaminari.Inazuma;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.Sql;
using Polars.CSharp.Linq.Tests.Sql;

namespace Inazuma.Tests;

/// <summary>
/// The SQL front end's functions and forms on this engine: the queries the Polars backend is tested with
/// (<see cref="SqlCases"/>) give DuckDB's rows over the same Parquet tables. A query that uses something of
/// <see cref="Refused"/> is refused by name instead; one that runs is no longer listed there.
/// </summary>
public sealed class SqlFunctionTests : IClassFixture<SqlFunctionTests.SqlData>
{
    /// <summary>What the engine has no kernel for yet, as the queries spell it: maps.</summary>
    private static readonly string[] Refused = ["MAP {"];

    /// <summary>How the engine names those in the parts of a plan it does not run: a refusal for anything else is a failure.</summary>
    private static readonly string[] RefusedParts = ["map_of("];

    private readonly SqlData _tables;

    public SqlFunctionTests(SqlData tables) => _tables = tables;

    /// <summary>The tables of the queries, written by DuckDB into a directory of the tests' own, deleted with the class.</summary>
    public sealed class SqlData : IDisposable
    {
        public string Directory { get; } = System.IO.Directory.CreateTempSubdirectory("inazuma-sql").FullName;

        internal SqlCatalog Catalog { get; } = new();

        public SqlData()
        {
            SqlOracle.WriteTables(Directory);
            foreach (string path in System.IO.Directory.GetFiles(Directory, "*.parquet"))
            {
                Catalog.Register(Path.GetFileNameWithoutExtension(path), ParquetBatchSource.Open(path));
            }
        }

        public void Dispose() => System.IO.Directory.Delete(Directory, recursive: true);
    }

    [Theory]
    [MemberData(nameof(SqlCases.Functions), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Syntax), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Kernels), MemberType = typeof(SqlCases))]
    public void GivesDuckDBsRows(string sql)
    {
        bool refused = Refused.Any(sql.Contains);
        List<object?[]> actual;
        try
        {
            var (plan, sources, inOrder) = SqlFrontend.Plan(_tables.Catalog, new MemoryBatchSourceTests.Backend(), sql);
            using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 2), inOrder).Execute();
            actual = Tables.Rows(stream);
        }
        catch (UnsupportedPlanException e) when (refused)
        {
            Assert.NotEmpty(e.Parts);
            Assert.All(e.Parts, part => Assert.True(RefusedParts.Any(part.Contains), $"Refused for something that is not listed: {part}"));
            return;
        }
        Assert.False(refused, $"The engine runs this now: take what it uses off {nameof(Refused)}.");
        List<object?[]> expected = SqlOracle.DuckDbRows(_tables.Directory, sql);
        string? difference = SqlOracle.Difference(expected, actual);
        Assert.True(difference is null, $"{difference}; {expected.Count} rows expected, {actual.Count} given");
    }

    private List<object?[]> Rows(string sql)
    {
        var (plan, sources, inOrder) = SqlFrontend.Plan(_tables.Catalog, new MemoryBatchSourceTests.Backend(), sql);
        using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 2), inOrder).Execute();
        return Tables.Rows(stream);
    }

    /// <summary>
    /// A floating number as text is laid out our own way where DuckDB's differs: no zero before a negative exponent's one digit (DuckDB:
    /// 1.5e-07), a small number in plain digits down to five zeros (1e-05), NaN by its name in .NET (nan), a REAL beyond twelve digits
    /// with an exponent (1000000000000000.0).
    /// </summary>
    [Theory]
    [InlineData("1.5e-7", "1.5e-7", "1.5e-7")]
    [InlineData("1e-5", "0.00001", "0.00001")]
    [InlineData("1e-6", "1e-6", "0.000001")]
    [InlineData("NaN", "NaN", "NaN")]
    [InlineData("-Infinity", "-inf", "-inf")]
    [InlineData("inf", "inf", "inf")]
    [InlineData("1e15", "1000000000000000.0", "1e+15")]
    [InlineData("1e16", "1e+16", "1e+16")]
    [InlineData("-0", "-0.0", "-0.0")]
    [InlineData("0.1", "0.1", "0.1")]
    [InlineData("123456789.125", "123456789.125", "123456790.0")]
    [InlineData("1e300", "1e+300", "inf")]
    public void AFloatingNumberAsText_IsLaidOutOurWay(string number, string asDouble, string asReal)
    {
        object?[] row = Assert.Single(Rows($"SELECT CAST(CAST(s AS DOUBLE) AS VARCHAR), CAST(CAST(s AS REAL) AS VARCHAR) FROM (VALUES ('{number}'), ('{number}')) w(s) LIMIT 1"));
        Assert.Equal([asDouble, asReal], row);
    }

    /// <summary>
    /// Text converts where it is exactly a value of the type, and is never rounded: where DuckDB rounds a number with places to an
    /// integer or to a decimal's scale, reads 0x10 and 1_000, a date without its zeros and a time with an offset, there is no value.
    /// </summary>
    [Theory]
    [InlineData("INTEGER", "1.5", null)]
    [InlineData("INTEGER", ".5", null)]
    [InlineData("INTEGER", "1e-3", null)]
    [InlineData("INTEGER", "0x10", null)]
    [InlineData("INTEGER", "1_000", null)]
    [InlineData("INTEGER", "−5", null)]
    [InlineData("INTEGER", "+-5", null)]
    [InlineData("INTEGER", "1e", null)]
    [InlineData("INTEGER", "１２", null)]
    [InlineData("INTEGER", "2147483648", null)]
    [InlineData("INTEGER", "2147483647", 2147483647)]
    [InlineData("INTEGER", "-2147483648.0", -2147483648)]
    [InlineData("INTEGER", "1.50e1", 15)]
    [InlineData("SMALLINT", "1e5", null)]
    [InlineData("SMALLINT", "-32768", (short)-32768)]
    [InlineData("BIGINT", "9223372036854775808", null)]
    [InlineData("BIGINT", "9223372036854775807", 9223372036854775807)]
    [InlineData("BIGINT", "1e18", 1000000000000000000)]
    [InlineData("BIGINT", "123456789012345678901234567890123456789012", null)]
    [InlineData("DECIMAL(7,2)", "1.005", null)]
    [InlineData("DECIMAL(7,2)", "123456.7", null)]
    [InlineData("DECIMAL(7,2)", "1_000", null)]
    [InlineData("BOOLEAN", "yes", true)]
    [InlineData("BOOLEAN", "No", false)]
    [InlineData("BOOLEAN", "y", true)]
    [InlineData("BOOLEAN", "N", false)]
    [InlineData("BOOLEAN", "on", null)]
    [InlineData("BOOLEAN", "fAlSe", false)]
    [InlineData("BOOLEAN", "T", true)]
    [InlineData("DOUBLE", "0x10", null)]
    [InlineData("DOUBLE", "1,5", null)]
    [InlineData("DATE", "2024-1-1", null)]
    [InlineData("DATE", "20240229", null)]
    [InlineData("DATE", "2024-02-29 13:45:56+02:00", null)]
    [InlineData("TIMESTAMP", "2024-02-29 13:45:56Z", null)]
    [InlineData("TIMESTAMP", "2024-02-29 13:45:56.123456789", null)]
    public void TextThatIsNoValueOfTheType_DoesNotConvert(string type, string text, object? expected)
    {
        Assert.Equal([expected], Assert.Single(Rows($"SELECT TRY_CAST(s AS {type}) FROM (VALUES ('{text}'), ('{text}')) w(s) LIMIT 1")));
        if (expected is null) Assert.Contains($"'{text}'", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS {type}) FROM (VALUES ('{text}'), ('{text}')) w(s)")).Message);
        else Assert.Equal([expected], Assert.Single(Rows($"SELECT CAST(s AS {type}) FROM (VALUES ('{text}'), ('{text}')) w(s) LIMIT 1")));
    }

    /// <summary>Text with space around it is read without; a time is read to the unit's digits, also before 1970; a date is that of a time's text.</summary>
    [Fact]
    public void DatesAndTimesOfText_AreReadByTheirIsoForms()
    {
        List<object?[]> rows = Rows("""
            SELECT TRY_CAST(s AS TIMESTAMP), TRY_CAST(s AS DATE), CAST(TRY_CAST(s AS TIMESTAMP) AS VARCHAR) FROM (VALUES
            (' 2024-01-01 '), ('2024-02-29 13:45:56.1234567'), ('1969-12-31 23:59:59.9999999'), ('2024-02-29t13:45'), ('2024-02-30'), (NULL)) w(s)
            """);
        Assert.Equal(
            (object?[][])[
                [new DateTime(2024, 1, 1), new DateOnly(2024, 1, 1), "2024-01-01 00:00:00"],
                [new DateTime(2024, 2, 29, 13, 45, 56).AddTicks(1234560), new DateOnly(2024, 2, 29), "2024-02-29 13:45:56.123456"],
                [new DateTime(1969, 12, 31, 23, 59, 59).AddTicks(9999990), new DateOnly(1969, 12, 31), "1969-12-31 23:59:59.999999"],
                [new DateTime(2024, 2, 29, 13, 45, 0), new DateOnly(2024, 2, 29), "2024-02-29 13:45:00"],
                [null, null, null],
                [null, null, null],
            ],
            rows);
        // The date of a time before 1970 is the day it lies in (CAST reads the date itself, TRY_CAST the date of the time read).
        Assert.Equal((object?[][])[[new DateOnly(1969, 12, 31)], [new DateOnly(1600, 2, 29)], [new DateOnly(1970, 1, 1)]],
            Rows("SELECT CAST(s AS DATE) FROM (VALUES ('1969-12-31 23:59:59.5'), ('1600-02-29 00:00:01'), ('1970-01-01 00:00')) w(s)"));
    }

    /// <summary>A CAST of text that is no value fails the query on the rows that reach it alone, saying the text, the type, what converts and what to write instead.</summary>
    [Fact]
    public void ACastOfTextThatDoesNotConvert_FailsByName()
    {
        const string Texts = "(VALUES ('12'), ('1.5'), ('70000'), ('x'), (NULL)) w(s)";
        InvalidCastException whole = Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS INTEGER) FROM {Texts} WHERE s <> 'x'"));
        Assert.Contains("The text '1.5' is no Int32: a whole number converts, as 12, 1e3 or 1.0 (to round a number with places, cast it to DOUBLE first; TRY_CAST gives null instead)", whole.Message);
        Assert.Contains("The text '70000' is a number outside the range of Int16", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS SMALLINT) FROM {Texts} WHERE s NOT IN ('x', '1.5')")).Message);
        Assert.Contains("The text '70000' is no Decimal128(4, 1): a number of up to 3 digits before the point and 1 after it converts", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS DECIMAL(4,1)) FROM {Texts} WHERE s <> 'x'")).Message);
        Assert.Contains("The text 'x' is no number", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS DOUBLE) FROM {Texts}")).Message);
        Assert.Contains("The text '12' is no Boolean: true / false, t / f, yes / no, y / n and 1 / 0 convert", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS BOOLEAN) FROM {Texts}")).Message);
        Assert.Contains("The text '12' is no Date32: ISO 8601 text converts", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS DATE) FROM {Texts}")).Message);
        Assert.Contains("is no Timestamp", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS TIMESTAMP) FROM {Texts}")).Message);
        // A text that no row reaches the cast with fails nothing: a filter before it, the other branch of a CASE, a guard beside it.
        Assert.Equal((object?[][])[[12], [null]], Rows($"SELECT CAST(s AS INTEGER) FROM {Texts} WHERE s = '12' OR s IS NULL"));
        Assert.Equal((object?[][])[[12], [-1], [70000], [-1], [null]], Rows($"SELECT CASE WHEN s IN ('1.5', 'x') THEN -1 ELSE CAST(s AS INTEGER) END FROM {Texts}"));
        Assert.Throws<InvalidCastException>(() => Rows($"SELECT CASE WHEN s = 'x' THEN -1 ELSE CAST(s AS INTEGER) END FROM {Texts}"));
    }
}
