using System.Data.Common;
using System.Globalization;
using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;
using SqlStatement = Kaminari.Sql.SqlStatement;

namespace Kaminari.Tests;

/// <summary>Texts of several statements, and what tells of the tables in rows: SHOW TABLES and DESCRIBE.</summary>
public sealed class SqlStatementsTests : IDisposable
{
    private readonly SqlCatalog _catalog = new();

    public void Dispose() => _catalog.Dispose();

    private static string[] Rows(Query query)
    {
        using DbDataReader reader = query.ToDataReader();
        List<string> rows = [];
        while (reader.Read()) rows.Add(string.Join(" ", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "-" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        return [.. rows];
    }

    [Fact]
    public void Statements_RunOneByOne_OverWhatTheOnesBeforeMade()
    {
        const string text = """
            -- two; of these are empty
            ; CREATE TABLE t (id INTEGER);
            INSERT INTO t VALUES (@a), (@b);;
            SELECT count(*) FROM t
              WHERE id > @a;
            WITH s AS (SELECT 9 AS id) DELETE FROM t WHERE id IN (SELECT id FROM s);
            """;
        IReadOnlyList<SqlStatement> statements = _catalog.Statements(text, ("a", 1), ("b", 9));

        Assert.Equal([2, 3, 4, 6], statements.Select(static s => s.Line));
        Assert.Equal([false, false, true, false], statements.Select(static s => s.GivesRows));
        Assert.Equal("INSERT INTO t VALUES (@a), (@b)", statements[1].Text);
        Assert.Equal([0, 2], statements.Take(2).Select(static s => s.Execute()));
        Query count = statements[2].Query();
        Assert.Equal(1, statements[3].Execute());
        // (The rows there were as the query was made; it is made anew by another call.)
        Assert.Equal(["1"], Rows(count));
        Assert.Equal(["0"], Rows(statements[2].Query()));
        Assert.Empty(_catalog.Statements("-- nothing"));
    }

    [Fact]
    public async Task ExecuteAll_KeepsWhatRanBeforeAFailure_AndSaysWhereItIs()
    {
        int id = 7;
        await _catalog.ExecuteAllAsync($"CREATE TABLE t (id INTEGER); INSERT INTO t VALUES ({id})");

        const string text = "INSERT INTO t VALUES (8);\nINSERT INTO u VALUES (9);\nINSERT INTO t VALUES (10)";
        SqlException error = Assert.Throws<SqlException>(() => _catalog.ExecuteAll(text));

        Assert.Equal(text.IndexOf("u VALUES", StringComparison.Ordinal), error.Span.Start);
        Assert.Contains("(line 2, column 13)", error.Message);
        Assert.Equal(["7", "8"], Rows(_catalog.Query("SELECT id FROM t ORDER BY id")));
    }

    [Theory]
    [InlineData("DROP TABLE t; SELEC 1", "SELEC", "Expected a statement, found 'SELEC'")]
    [InlineData("DROP TABLE t; SELECT 1", "SELECT 1", "This statement gives rows, and ExecuteAll reads none")]
    [InlineData("DROP TABLE t DROP TABLE t", "DROP", "Expected ';' or the end of the text after the statement, found 'DROP'")]
    public void ExecuteAll_RunsNothingOfATextItCannotRun(string text, string place, string reason)
    {
        _catalog.Execute("CREATE TABLE t (id INTEGER)");
        SqlException error = Assert.Throws<SqlException>(() => _catalog.ExecuteAll(text));
        Assert.Equal((place, reason), (text.Substring(error.Span.Start, error.Span.Length), error.Reason));
        Assert.Equal(["t TABLE"], Rows(_catalog.Query("SHOW TABLES")));
    }

    [Fact]
    public void AStatement_IsReadOrRunByWhatItIs()
    {
        IReadOnlyList<SqlStatement> statements = _catalog.Statements("SELECT 1; CREATE TABLE t (id INTEGER)");
        Assert.Contains("Execute reads none", Assert.Throws<SqlException>(() => statements[0].Execute()).Message);
        Assert.Contains("line 1 gives no rows", Assert.Throws<InvalidOperationException>(() => statements[1].Query()).Message);
    }

    [Fact]
    public void Show_NamesTheTables_AndDescribeTheirColumns()
    {
        Assert.Empty(Rows(_catalog.Query("SHOW TABLES")));
        _catalog.Add("added", Query.ScanRows((List<int>)[1]));
        _catalog.ExecuteAll("""
            CREATE TABLE t (id INTEGER NOT NULL, qty DECIMAL(9, 2) DEFAULT 1 + 1, tags VARCHAR[]);
            CREATE VIEW v AS SELECT id, qty > 1 AS big FROM t
            """);

        Assert.Equal(["added ADDED", "t TABLE", "v VIEW"], Rows(_catalog.Query("SHOW TABLES")));
        Assert.Equal(["id INTEGER NO -", "qty DECIMAL(9, 2) YES 1 + 1", "tags VARCHAR[] YES -"], Rows(_catalog.Query("DESCRIBE t")));
        Assert.Equal(["id INTEGER NO -", "big BOOLEAN YES -"], Rows(_catalog.Query("DESCRIBE TABLE v")));
        Assert.Equal(["value INTEGER NO -"], Rows(_catalog.Query("DESC SELECT * FROM added")));
        Assert.Equal(["column_name", "column_type", "null", "default"], _catalog.Query("DESCRIBE t").Schema.Select(static c => c.Name));
        Assert.Contains("does not let the text", Assert.Throws<SqlException>(() => _catalog.Query("DESCRIBE 'a.csv'")).Message);
        Assert.Contains("DESCRIBE t gives the columns", Assert.Throws<SqlException>(() => _catalog.Query("SHOW t")).Message);
    }
}
