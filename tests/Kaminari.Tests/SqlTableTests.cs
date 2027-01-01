using System.Data.Common;
using System.Globalization;
using Apache.Arrow;
using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>
/// Tables and views made in SQL, and the statements that change them: what each leaves, what it is counted as, and what is told where it cannot be done. (Expected rows are DuckDB's,
/// but for MERGE, which goes by names and refuses a row that is updated twice, as Spark's.)
/// </summary>
public sealed class SqlTableTests : IDisposable
{
    private readonly SqlCatalog _catalog = new();

    public SqlTableTests()
    {
        Run("CREATE TABLE t (id INTEGER NOT NULL, qty INTEGER DEFAULT 1 + 1, name VARCHAR DEFAULT 'none')", 0);
        Run("INSERT INTO t VALUES (1, 10, 'a'), (2, 20, NULL), (3, NULL, 'c')", 3);
    }

    public void Dispose() => _catalog.Dispose();

    private void Run(string sql, long rows) => Assert.Equal(rows, _catalog.Execute(sql));

    // The rows of a table, in the order of all columns.
    private string[] Rows(string table = "t")
    {
        using DbDataReader reader = _catalog.Query($"SELECT * FROM {table} ORDER BY ALL".ToString()).ToDataReader();
        List<string> rows = [];
        while (reader.Read()) rows.Add(string.Join(" ", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "-" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        return [.. rows];
    }

    private SqlException Refused(string sql, string place, string reason)
    {
        SqlException error = Assert.Throws<SqlException>(() => _catalog.Execute(sql));
        Assert.Equal((place, reason), (sql.Substring(error.Span.Start, error.Span.Length), error.Reason));
        return error;
    }

    [Theory]
    // Each value is cast by itself; a column left out has its DEFAULT, or is null.
    [InlineData("INSERT INTO t VALUES (4.4, '7', 5), (5, DEFAULT, DEFAULT)", 2, "4 7 5", "5 2 none")]
    [InlineData("INSERT INTO t (name, id) SELECT upper(name), id + 10 FROM t WHERE id <> 2", 2, "11 2 A", "13 2 C")]
    [InlineData("INSERT INTO t BY NAME SELECT 'n' AS Name, 9 AS ID", 1, "9 2 n")]
    [InlineData("WITH c AS (SELECT 8 AS x) INSERT INTO t (id) SELECT x FROM c", 1, "8 2 none")]
    public void Insert_AddsRows(string sql, long count, params string[] added)
    {
        Run(sql, count);
        Assert.Equal((string[])["1 10 a", "2 20 -", "3 - c", .. added], Rows().OrderBy(static r => int.Parse(r.Split(' ')[0], CultureInfo.InvariantCulture)));
    }

    [Theory]
    // (Every value is of the row as it was; a condition that is null takes no row.)
    [InlineData("UPDATE t SET id = qty, qty = id WHERE qty > 5", 2, "3 - c", "10 1 a", "20 2 -")]
    [InlineData("UPDATE t x SET qty = (SELECT max(id) FROM t) * x.id, name = DEFAULT WHERE EXISTS (SELECT 1 FROM t WHERE t.id = x.id + 1)", 2, "1 3 none", "2 6 none", "3 - c")]
    [InlineData("DELETE FROM t WHERE qty > 10", 1, "1 10 a", "3 - c")]
    [InlineData("DELETE FROM t WHERE id IN (SELECT id + 1 FROM t)", 2, "1 10 a")]
    [InlineData("TRUNCATE TABLE t", 3)]
    [InlineData("ALTER TABLE t ADD COLUMN day DATE", 0, "1 10 a -", "2 20 - -", "3 - c -")]
    [InlineData("ALTER TABLE t DROP COLUMN qty", 0, "1 a", "2 -", "3 c")]
    [InlineData("ALTER TABLE t ALTER qty TYPE VARCHAR USING qty || '!'", 0, "1 10! a", "2 20! -", "3 - c")]
    [InlineData("CREATE OR REPLACE TABLE t (a, b) AS SELECT id, NULL::DOUBLE FROM t WHERE id = 1", 1, "1 -")]
    public void AChange_LeavesTheseRows(string sql, long count, params string[] left)
    {
        Run(sql, count);
        Assert.Equal(left, Rows());
    }

    [Theory]
    [InlineData("WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *", 3, "1 10 a", "2 200 B", "3 - c", "4 400 D", "5 500 E")]
    // (A row of the source that no clause takes is none of the table's.)
    [InlineData("WHEN MATCHED THEN DELETE WHEN NOT MATCHED AND s.id > 4 THEN INSERT (id, name) VALUES (id, 'new')", 2, "1 10 a", "3 - c", "5 2 new")]
    [InlineData("WHEN MATCHED AND t.qty > 99 THEN DELETE WHEN MATCHED THEN UPDATE SET qty = t.qty + s.qty WHEN NOT MATCHED BY SOURCE AND id = 1 THEN UPDATE SET name = 'gone' WHEN NOT MATCHED BY SOURCE THEN DELETE", 3, "1 10 gone", "2 220 -")]
    [InlineData("WHEN MATCHED THEN DO NOTHING", 0, "1 10 a", "2 20 -", "3 - c")]
    public async Task Merge_TakesEachRowByItsClause(string clauses, long count, params string[] left)
    {
        // (The source has the columns in another order.)
        Run("CREATE TABLE s AS SELECT * FROM (VALUES ('B', 2, 200), ('D', 4, 400), ('E', 5, 500)) v(name, id, qty)", 3);
        Assert.Equal(count, await _catalog.ExecuteAsync("MERGE INTO t USING s ON t.id = s.id " + clauses));
        Assert.Equal(left, Rows());
    }

    [Fact]
    public void ARowOfSeveralMatches_IsDeletedOnce_AndNotUpdated()
    {
        const string Twice = "MERGE INTO t USING (SELECT * FROM (VALUES (2, 1), (2, 2), (3, 1)) v(id, n)) s ON t.id = s.id ";
        SqlException error = Refused(Twice + "WHEN MATCHED AND s.n = 1 THEN UPDATE SET qty = n", "t.id = s.id", "A row of t meets 2 rows of s, and can be updated by one alone: (id = 2, qty = 20, name = null)");
        Assert.Contains("DISTINCT ON", error.Message);
        Run(Twice + "WHEN MATCHED AND s.n = 2 THEN DELETE", 1);
        Assert.Equal(["1 10 a", "3 - c"], Rows());
    }

    [Fact]
    public void WhetherARowIsTaken_IsAskedOnce()
    {
        Run("CREATE TABLE r AS SELECT 0 AS a, 0 AS b FROM range(1000)", 1000);
        long taken = _catalog.Execute("UPDATE r SET a = 1, b = 1 WHERE random() < 0.5");
        Assert.InRange(taken, 300, 700);
        Assert.Equal([(taken, 0L)], _catalog.Query("SELECT sum(a)::BIGINT, count(*) FILTER (WHERE a <> b) FROM r").ToList<(long, long)>());
    }

    /// <summary>A table of batches of 100, 10 and 1 rows, as INSERT leaves them, rows of which are updated: in the first and the last, in the second alone, in none and in all.</summary>
    [Theory]
    [InlineData("b.id % 110 = 0")]
    [InlineData("b.id IN (SELECT id + 100 FROM t)")]
    [InlineData("b.id < 0")]
    [InlineData("b.id >= 0")]
    public void AnUpdate_OfSomeBatches_LeavesTheOthersAsTheyAre(string condition)
    {
        Run("CREATE TABLE b AS SELECT i AS id, 'n' || i AS name, i AS old FROM range(100) r(i)", 100);
        Run("INSERT INTO b SELECT i, 'n' || i, i FROM range(100, 110) r(i)", 10);
        Run("INSERT INTO b VALUES (110, NULL, 110)", 1);
        long taken = _catalog.Query("SELECT count(*) FROM b WHERE " + condition).ToList<long>()[0];
        string[] expected = [.. _catalog.Query($"SELECT id + CASE WHEN {condition} THEN 1000 ELSE 0 END, CASE WHEN {condition} THEN 'was ' || name ELSE name END, old FROM b ORDER BY old".ToString()).ToList<(long, string?, long)>().Select(static r => r.ToString())];
        Run($"UPDATE b SET id = id + 1000, name = 'was ' || name WHERE {condition}", taken);
        Assert.Equal(expected, _catalog.Query("SELECT * FROM b ORDER BY old").ToList<(long, string?, long)>().Select(static r => r.ToString()));
    }

    [Fact]
    public void BatchesReplaced_AreCutInAnyWay_AndTheOthersShareTheirMemory()
    {
        using SqlCatalog catalog = new();
        using DataFrame rows = catalog.Query("SELECT i FROM range(10) r(i)").ToDataFrame();
        using HeldRows held = new(rows.Rows.Schema, [Cut(0, 3), Cut(3, 2), Cut(5, 1), Cut(6, 4)]);
        // (The second and the fourth, their rows cut as 1 and 5.)
        using HeldRows replaced = held.Replace([1, 3], [Cut(0, 1), Cut(0, 5)]);
        using DataFrame all = new(replaced.Share());
        Assert.Equal([0, 1, 2, 0, 0, 1, 2, 3, 4, 5], all.AsQuery().ToList<long>());
        Assert.True(Values(held, 0).Overlaps(Values(replaced, 0)));

        RecordBatch Cut(int start, int length) => Kaminari.Sazanami.Arrow.Compute.ArrowBatches.SliceShared(rows.Rows[0].Schema, [.. rows.Rows[0].Arrays], start, length);
        static ReadOnlySpan<byte> Values(HeldRows of, int batch) => of[batch].Column(0).Data.Buffers[1].Span;
    }

    [Theory]
    [InlineData("INSERT INTO t VALUES (1, 2)", "1, 2", "2 values for 3 columns: id, qty, name")]
    [InlineData("INSERT INTO t (id, nam) VALUES (1, 2)", "nam", "The table t has no column nam")]
    [InlineData("INSERT INTO t (id, qty) VALUES (4, 5), (5, 'x')", "t", "A value for the column qty of t (INTEGER) fails: The text 'x' is no Int32: a whole number converts, as 12, 1e3 or 1.0 (to round a number with places, cast it to DOUBLE first; TRY_CAST gives null instead)")]
    [InlineData("INSERT INTO t (id, qty) VALUES (4, 3000000000)", "t", "A value for the column qty of t (INTEGER) fails: a number is outside the range of the type")]
    [InlineData("INSERT INTO t (id, qty) VALUES (4, DATE '2024-01-31')", "DATE '2024-01-31'", "Cannot cast DATE to INTEGER, the type of the column qty")]
    [InlineData("INSERT INTO t (qty) VALUES (4)", "t", "The column id of t is NOT NULL, and a row has none there: (id = null, qty = 4, name = \"none\")")]
    [InlineData("UPDATE t SET id = NULL WHERE id = 2", "t", "The column id of t is NOT NULL, and a row has none there: (id = null, qty = 20, name = null)")]
    [InlineData("UPDATE t SET qty = 1, qty = 2", "qty", "The column qty is named twice")]
    [InlineData("UPDATE t SET qty = max(id)", "max(id)", "SET takes a value of the row, and an aggregate is one of many rows")]
    [InlineData("UPDATE t SET qty = 1 FROM v", "FROM", "UPDATE ... FROM is not supported: a row that meets two others would get the values of either")]
    [InlineData("DELETE FROM t RETURNING *", "RETURNING", "RETURNING is not supported")]
    [InlineData("DELETE FROM v", "v", "v is a view, which has no rows of its own")]
    [InlineData("INSERT INTO given VALUES (1)", "given", "given was added by the program, and SQL only reads it")]
    [InlineData("DROP TABLE given", "given", "given was added by the program, which takes it away too")]
    [InlineData("DROP TABLE tt", "tt", "Unknown table tt")]
    [InlineData("DROP TABLE v", "v", "v is a view, no table")]
    [InlineData("CREATE TABLE T (a INTEGER)", "T", "There is a table T")]
    [InlineData("CREATE OR REPLACE VIEW t AS SELECT 1", "t", "There is a table t, and tables and views share their names")]
    [InlineData("CREATE OR REPLACE VIEW v AS SELECT * FROM w", "w", "The view w cannot be read: The view v reads itself")]
    [InlineData("CREATE TABLE n AS SELECT NULL AS a", "n", "The column a is NULL alone, which has no type")]
    [InlineData("CREATE TABLE n (a INTEGER DEFAULT b)", "b", "The DEFAULT of a is a value worked out without a row: b is no parameter of a()")]
    [InlineData("CREATE TABLE n (a INTEGER PRIMARY KEY)", "PRIMARY", "Keys are not kept")]
    [InlineData("CREATE TABLE lake.n (a INTEGER)", "lake.n", "The name lake.n has 2 parts, and a table of this catalog has one")]
    [InlineData("ALTER TABLE t ADD COLUMN e INTEGER NOT NULL", "t", "The column e of t is NOT NULL, and a row has none there: (id = 1, qty = 10, name = \"a\", e = null)")]
    [InlineData("ALTER TABLE t RENAME qty TO Name", "Name", "The table t has a column name")]
    [InlineData("ALTER TABLE t ALTER name TYPE DATE", "DATE", "The DEFAULT of name is no DATE: 'none' is not a date", true)]
    [InlineData("MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *", "WHEN MATCHED THEN UPDATE SET *", "The source has no column qty, and * takes every column of t from it")]
    [InlineData("MERGE INTO t USING v ON t.id = v.id WHEN MATCHED THEN DELETE WHEN MATCHED THEN DO NOTHING", "WHEN MATCHED THEN DO NOTHING", "No row comes to this clause: one before it takes every row of its kind")]
    [InlineData("BEGIN", "BEGIN", "There are no transactions of several statements")]
    [InlineData("DELETE FROM t; DELETE FROM t", "DELETE", "A second statement begins here, and one is run at a time")]
    [InlineData("UPDTE t SET qty = 1", "UPDTE", "Expected a statement, found 'UPDTE'")]
    public void WhatCannotBeDone_IsToldAtItsPlace_AndChangesNothing(string sql, string place, string reason, bool startsSo = false)
    {
        _catalog.Add("given", _catalog.Query("SELECT 1 AS a"));
        Run("CREATE VIEW v AS SELECT id FROM t", 0);
        Run("CREATE VIEW w AS SELECT id FROM v", 0);
        SqlException error = Assert.Throws<SqlException>(() => _catalog.Execute(sql));
        Assert.Equal((place, reason), (sql.Substring(error.Span.Start, error.Span.Length), startsSo ? error.Reason[..Math.Min(reason.Length, error.Reason.Length)] : error.Reason));
        Assert.Equal(["1 10 a", "2 20 -", "3 - c"], Rows());
        Assert.Equal(["1", "2", "3"], Rows("w"));
    }

    [Fact]
    public void AView_IsReadAnew()
    {
        Assert.Equal(0, _catalog.Execute("CREATE VIEW v (n) AS SELECT qty FROM t WHERE id >= @least", ("least", 2)));
        Run("CREATE VIEW w AS SELECT n + 1 AS n FROM v", 0);
        Run("INSERT INTO t VALUES (4, 40, 'd')", 1);
        Assert.Equal(["-", "21", "41"], Rows("w"));
        Run("ALTER TABLE t RENAME TO u", 0);
        SqlException error = Assert.Throws<SqlException>(() => _catalog.Query("SELECT * FROM w"));
        Assert.Equal("The view w cannot be read: The view v cannot be read: Unknown table t", error.Reason);
        Run("CREATE TABLE t AS SELECT 7 AS id, 70 AS qty", 1);
        Assert.Equal(["71"], Rows("w"));
        // (Of its own name within the query: a common table expression's.)
        Assert.Equal([1], _catalog.Query("WITH v AS (SELECT 1 AS n) SELECT n FROM v").ToList<int>());
    }

    [Fact]
    public void AViewOfFiles_ListsThemEachTime_WhereTheProgramLetsIt()
    {
        string folder = Directory.CreateTempSubdirectory("kaminari-view").FullName;
        try
        {
            using SqlCatalog catalog = new() { AllowFileReads = true };
            string files = Path.Combine(folder, "*.csv");
            void Write(int a) => Assert.Equal(1, catalog.Execute("COPY (SELECT @a AS a) TO @path", ("a", a), ("path", Path.Combine(folder, $"{a}.csv"))));
            Write(1);
            Assert.Equal(0, catalog.Execute($"CREATE VIEW v AS SELECT a FROM '{files}'".ToString()));
            Assert.Equal(0, catalog.Execute("CREATE VIEW w AS SELECT a * 2 AS a FROM v"));
            Write(2);
            Assert.Equal([2L, 4L], catalog.Query("SELECT a FROM w ORDER BY a").ToList<long>());
            Assert.Contains("does not let the text of a query name files", Assert.Throws<SqlException>(() => _catalog.Execute($"CREATE VIEW v AS SELECT a FROM '{files}'".ToString())).Reason);
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    /// <summary>A query is a statement: each run reads what there is then, through LINQ and other catalogs too. Rows that are to stay are a frame.</summary>
    [Fact]
    public void AQuery_ReadsTheRowsThereAre_EachTimeItRuns()
    {
        Query all = _catalog.Query("SELECT * FROM t ORDER BY id");
        Query ids = _catalog.Query("SELECT id FROM t ORDER BY id");
        Query<int> typed = ids.As<int>();
        IQueryable<int> steps = typed.Where(static id => id > 1);
        _catalog.Add("view", ids);
        _catalog.Add("linq", steps);
        using SqlCatalog other = new();
        other.Add("far", _catalog.Query("SELECT id FROM linq"));
        Query far = other.Query("SELECT sum(id)::INTEGER FROM far");
        using DataFrame kept = ids.ToDataFrame();
        Assert.Equal([5], far.ToList<int>());
        Assert.Equal(5, steps.Sum());

        Run("DELETE FROM t WHERE id = 3", 1);
        Run("ALTER TABLE t DROP COLUMN name", 0);
        Assert.Equal([1, 2], ids.ToList<int>());
        Assert.Equal(["id", "qty"], all.Schema.Select(static c => c.Name));
        Assert.Equal([(1, 10), (2, 20)], all.ToList<(int, int)>());
        Assert.Equal([1, 2], typed);
        Assert.Equal(2, steps.Sum());
        Assert.Equal(["1", "2"], Rows("view"));
        Assert.Equal([2], far.ToList<int>());
        Assert.Equal([1, 2, 3], kept.AsQuery().As<int>());
        Assert.Equal(["far"], other.Query("SHOW TABLES").ToList<(string, string)>().Select(static t => t.Item1));

        // (A run goes on over the rows it began with.)
        using (DbDataReader reading = ids.ToDataReader())
        {
            Run("DROP TABLE t", 0);
            Assert.True(reading.Read());
            Assert.Equal(1, reading.GetInt32(0));
        }
        Assert.Equal("Unknown table t", Assert.Throws<SqlException>(() => far.ToList<int>()).Reason);
        Run("CREATE TABLE t AS SELECT 7 AS id", 1);
        Assert.Equal([7], far.ToList<int>());
    }

    [Fact]
    public void AQuery_InThePlaceOfATableItReads_IsRefused()
    {
        Query big = _catalog.Query("SELECT * FROM t WHERE id > 1");
        Assert.True(_catalog.Remove("t"));
        Assert.StartsWith("A query reads itself", Assert.Throws<ArgumentException>(() => _catalog.Add("t", big)).Message);
        Assert.Empty(_catalog.Query("SHOW TABLES").ToList<(string, string)>());
    }

    [Fact]
    public void OnceTheCatalogIsDisposed_AQueryOverItsTablesFails()
    {
        Query last = _catalog.Query("SELECT id FROM t");
        using DataFrame rows = last.ToDataFrame();
        _catalog.Dispose();
        Assert.Contains("The catalog that made the table was disposed", Assert.Throws<ObjectDisposedException>(() => last.ToList<int>()).Message);
        Assert.Throws<ObjectDisposedException>(() => _catalog.Query("SELECT 1"));
        Assert.Equal(3, rows.RowCount);
    }

    /// <summary>Rows added one at a time become few batches, whose texts lie in few buffers: else each more would take longer than the one before.</summary>
    [Fact]
    public void RowsAddedOneByOne_AreJoined()
    {
        const int Rows = 300;
        using SqlCatalog catalog = new();
        catalog.Execute("CREATE TABLE one AS SELECT 0 AS id, 'a text that no view holds inline' AS name");
        using DataFrame one = catalog.Query("SELECT * FROM one").ToDataFrame();
        HeldRows held = one.Rows.Share();
        for (int i = 1; i < Rows; i++)
        {
            using DataFrame next = catalog.Query("SELECT id + @i AS id, CASE WHEN @i % 3 > 0 THEN name || @i END AS name FROM one", ("i", i)).ToDataFrame();
            HeldRows longer = held.Append([ArrowBatchesOf(next)]);
            held.Dispose();
            held = longer;
        }
        using DataFrame all = new(held);
        Assert.InRange(held.Batches, 1, 10);
        Assert.All(Enumerable.Range(0, held.Batches), b => Assert.InRange(held[b].Column(1).Data.Buffers.Length, 2, 3));
        Assert.Equal(Enumerable.Range(0, Rows).Select(static i => (i, i == 0 ? "a text that no view holds inline" : i % 3 > 0 ? $"a text that no view holds inline{i}" : null)), all.AsQuery().ToList<(int, string?)>());

        static RecordBatch ArrowBatchesOf(DataFrame frame) => Kaminari.Sazanami.Arrow.Compute.ArrowBatches.SliceShared(frame.Rows[0].Schema, [.. frame.Rows[0].Arrays], 0, 1);
    }
}
