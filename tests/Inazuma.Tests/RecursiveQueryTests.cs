using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Buffers;
using Polars.CSharp.Linq.Tests.Sql;

namespace Inazuma.Tests;

/// <summary>WITH RECURSIVE: the rows are DuckDB's, on one thread and on several, or those of another text where DuckDB has it otherwise.</summary>
public sealed class RecursiveQueryTests(SqlFunctionTests.SqlData tables) : IClassFixture<SqlFunctionTests.SqlData>
{
    private const string Graph = "e(p, c) AS (VALUES (1, 2), (1, 3), (2, 4), (3, 4), (4, 5), (5, 1), (7, 8), (NULL, 1), (4, NULL))";
    private const string Tree = "e AS (SELECT x AS c, x >> 1 AS p, 'n' || x::VARCHAR AS name FROM range(1, 20001) r(x))";

    internal static List<object?[]> Rows(SqlCatalog catalog, string sql, int threads)
    {
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        return Rows(CompiledQuery.Create(plan, sources, new(Threads: threads), inOrder));
    }

    private static List<object?[]> Rows(CompiledQuery query)
    {
        using IBatchStream stream = query.Execute();
        return Tables.Rows(stream);
    }

    private List<object?[]> Rows(string sql, int threads = 1) => Rows(tables.Catalog, sql, threads);

    private void Same(string sql, string? asDuckDb = null)
    {
        List<object?[]> expected = SqlOracle.DuckDbRows(tables.Directory, asDuckDb ?? sql);
        foreach (int threads in (int[])[1, 4])
        {
            string? difference = SqlOracle.Difference(expected, Rows(sql, threads));
            Assert.True(difference is null, $"{threads} threads: {difference}");
        }
    }

    [Theory]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 1000) SELECT count(*) AS c, sum(n) AS s, max(n) AS m FROM t")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 30) SELECT * FROM t ORDER BY n DESC LIMIT 4")]
    [InlineData($"WITH RECURSIVE {Graph}, t(n) AS (SELECT 1 UNION SELECT c FROM t JOIN e ON p = n) SELECT * FROM t ORDER BY n")] // round in a circle
    [InlineData($"WITH RECURSIVE {Graph}, t(n) AS (SELECT p FROM e UNION SELECT c FROM t JOIN e ON p = n) SELECT * FROM t ORDER BY n")]
    [InlineData($"WITH RECURSIVE {Graph}, t(n, d) AS (SELECT 1, 0 UNION ALL SELECT c, d + 1 FROM t JOIN e ON p = n WHERE d < 6) SELECT n, d, count(*) AS c FROM t GROUP BY n, d ORDER BY d, n")]
    [InlineData($"WITH RECURSIVE {Graph}, t(n, path) AS (SELECT 1, [1] UNION ALL SELECT c, path || [c] FROM t JOIN e ON p = n WHERE NOT list_contains(path, c)) SELECT n, len(path) AS l, path FROM t ORDER BY l, n, path")]
    [InlineData($"WITH RECURSIVE {Graph}, t(n, path) AS (SELECT 1, 'a' UNION SELECT c, path || '>' || c::VARCHAR FROM t JOIN e ON p = n WHERE length(path) < 20) SELECT * FROM t ORDER BY path, n")]
    [InlineData($"WITH RECURSIVE {Tree}, t(id, d) AS (SELECT c, 0 FROM e WHERE p = 0 UNION ALL SELECT c, d + 1 FROM t JOIN e ON p = id) SELECT d, count(*) AS n, sum(id) AS s FROM t GROUP BY d ORDER BY d")]
    [InlineData($"WITH RECURSIVE {Tree}, t(id, name, up) AS (SELECT c, name, NULL::VARCHAR FROM e WHERE c = 77 UNION ALL SELECT c, e.name, t.name FROM t JOIN e ON c = id >> 1) SELECT * FROM t ORDER BY id")]
    [InlineData($"WITH RECURSIVE {Tree}, t(id) AS (SELECT 1 UNION SELECT c FROM t JOIN e ON p = id UNION SELECT p FROM t JOIN e ON c = id) SELECT count(*) AS n, min(id) AS a, max(id) AS b FROM t",
        $"WITH RECURSIVE {Tree}, t(id) AS (SELECT 1 UNION (SELECT c FROM t JOIN e ON p = id UNION SELECT p FROM t JOIN e ON c = id)) SELECT count(*) AS n, min(id) AS a, max(id) AS b FROM t")]
    // The rows of the last round, read twice, in subqueries, on the side of an outer join that may be missing, in groups, windows and limits.
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT a.n + b.n FROM t a, t b WHERE a.n < 20) SELECT * FROM t ORDER BY n")]
    [InlineData($"WITH RECURSIVE {Graph}, t(n) AS (SELECT 1 UNION SELECT c FROM e WHERE p IN (SELECT n FROM t)) SELECT * FROM t ORDER BY n")]
    [InlineData($"WITH RECURSIVE {Graph}, t(n) AS (SELECT 1 UNION ALL SELECT c FROM e JOIN t ON p = n WHERE NOT EXISTS (SELECT 1 FROM t x WHERE x.n = c) AND n < 5) SELECT * FROM t ORDER BY n")]
    [InlineData($"WITH RECURSIVE {Graph}, t(n) AS (SELECT 1 UNION SELECT coalesce(t.n, 0) + 1 FROM e LEFT JOIN t ON p = n WHERE coalesce(t.n, 0) < 6) SELECT * FROM t ORDER BY n")]
    [InlineData($"WITH RECURSIVE {Graph}, t(n, c) AS (SELECT 1, 1 UNION ALL SELECT t.n + 1, e.c FROM t LEFT JOIN e ON p = t.n WHERE t.n < 9) SELECT * FROM t ORDER BY n, c")]
    [InlineData($"WITH RECURSIVE {Graph}, t(n, k) AS (SELECT 1, 0 UNION ALL SELECT coalesce(t.n, 0) + coalesce(e.p, 0), coalesce(t.k, 9) + 1 FROM t FULL JOIN e ON p = t.n WHERE coalesce(t.k, 9) < 4) SELECT * FROM t ORDER BY k, n")]
    [InlineData("WITH RECURSIVE t(n, k) AS (SELECT x, 0 FROM range(4) r(x) UNION ALL SELECT sum(n)::BIGINT, k + 1 FROM t WHERE k < 3 GROUP BY k) SELECT * FROM t ORDER BY k, n")]
    [InlineData("WITH RECURSIVE t(n, k) AS (SELECT x, 0 FROM range(3) r(x) UNION ALL SELECT row_number() OVER (ORDER BY n DESC) + k * 10, k + 1 FROM t WHERE k < 2) SELECT * FROM t ORDER BY k, n")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL (SELECT n + 1 FROM t WHERE n < 5 ORDER BY n LIMIT 1)) SELECT * FROM t ORDER BY n")]
    // Several to start from, several steps, and rows that are none.
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT 100 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT * FROM t ORDER BY n")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n * 2 FROM t WHERE n < 5 UNION ALL SELECT n * 3 FROM t WHERE n < 5) SELECT * FROM t ORDER BY n",
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL (SELECT n * 2 FROM t WHERE n < 5 UNION ALL SELECT n * 3 FROM t WHERE n < 5)) SELECT * FROM t ORDER BY n")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 WHERE false UNION ALL SELECT n + 1 FROM t) SELECT count(*) AS c FROM t")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT x FROM (VALUES (1), (1), (2), (NULL), (NULL)) v(x) UNION SELECT n FROM t) SELECT * FROM t ORDER BY n")]
    [InlineData("WITH RECURSIVE t(x) AS (SELECT 0.0::DOUBLE UNION SELECT -x FROM t) SELECT count(*) AS c FROM t")] // 0.0 is -0.0
    // Read several times, by a view of it, and beside others.
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 9), u AS (SELECT n * 2 AS m FROM t) SELECT a.n, b.n AS o, m FROM t a JOIN t b ON a.n = b.n + 1 JOIN u ON m = a.n ORDER BY 1")]
    [InlineData("WITH RECURSIVE a(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM a WHERE n < 4), b(m) AS (SELECT n FROM a UNION ALL SELECT m + 10 FROM b WHERE m < 20) SELECT count(*) AS c, sum(m) AS s FROM b")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + (SELECT max(m) FROM (WITH RECURSIVE i(m) AS (SELECT 1 UNION ALL SELECT m + 1 FROM i WHERE m < 3) SELECT * FROM i)) FROM t WHERE n < 10) SELECT * FROM t ORDER BY n")]
    [InlineData("WITH RECURSIVE t AS (SELECT 1 AS n UNION SELECT 2) SELECT * FROM t ORDER BY n")]
    [InlineData("WITH RECURSIVE t(t) AS (SELECT 1 AS t UNION ALL SELECT 2 ORDER BY t DESC LIMIT 1) SELECT * FROM t", "SELECT 2")] // the word, and no reading
    public void TheRows_AreDuckDbs(string sql, string? asDuckDb = null) => Same(sql, asDuckDb);

    /// <summary>A type is never narrowed without a word, as DuckDB narrows the step's to the first part's (SELECT 1 UNION ALL SELECT n + 0.5 gives it 1, 2, 3).</summary>
    [Fact]
    public void Types_AreThoseThePartsMeetIn()
    {
        Same("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n * 3000000000 FROM t WHERE n < 3) SELECT * FROM t ORDER BY n", "SELECT * FROM (VALUES (1::BIGINT), (3000000000)) ORDER BY 1");
        Same("WITH RECURSIVE t(n, s) AS (SELECT 1, NULL UNION ALL SELECT n + 1, 'a' FROM t WHERE n < 3) SELECT * FROM t ORDER BY n", "SELECT * FROM (VALUES (1, NULL), (2, 'a'), (3, 'a')) ORDER BY 1");
        Same("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n * 0.5e0 FROM t WHERE n > 0.2) SELECT * FROM t ORDER BY n", "SELECT * FROM (VALUES (0.125::DOUBLE), (0.25), (0.5), (1)) ORDER BY 1");
        Same("WITH RECURSIVE t(n, x) AS (SELECT 1, CAST(1 AS DECIMAL(10, 1)) UNION ALL SELECT n + 1, x + 0.5 FROM t WHERE n < 60) SELECT n, x FROM t ORDER BY n", "SELECT x + 1, (1 + x * 0.5)::DECIMAL(10, 1) FROM range(60) r(x) ORDER BY 1");
        Same("WITH RECURSIVE t(n) AS (SELECT NULL UNION SELECT n FROM t) SELECT n IS NULL AS x FROM t", "SELECT true");
        Assert.ThrowsAny<OverflowException>(() => Rows("WITH RECURSIVE t(n) AS (SELECT 9.5 UNION ALL SELECT n + 0.5 FROM t WHERE n < 20) SELECT * FROM t"));
    }

    [Theory]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 0.5 FROM t WHERE n < 3) SELECT * FROM t", "more places", "CAST(... AS DECIMAL(")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1.5 UNION ALL SELECT n * 1.1 FROM t WHERE n < 3) SELECT * FROM t", "more places", "CAST(")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT 'a' FROM t) SELECT * FROM t", "Column n of t is INTEGER", "")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT [1] UNION ALL SELECT [n] FROM t) SELECT * FROM t", "Column n of t is INTEGER[]", "")] // a list deeper by one each round
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5 ORDER BY n) SELECT * FROM t", "ORDER BY of the recursive query t itself", "FROM t ORDER BY")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t LIMIT 5) SELECT * FROM t", "LIMIT of the recursive query t itself", "FROM t LIMIT")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT n FROM t UNION ALL SELECT 1) SELECT * FROM t", "The first part of the recursive query t reads itself", "UNION ALL SELECT ... FROM t")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT n FROM t) SELECT * FROM t", "has no part to start from", "UNION ALL")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 EXCEPT SELECT n FROM t) SELECT * FROM t", "has no part to start from", "UNION ALL")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT n + 1 FROM t WHERE n < 3 UNION ALL SELECT n FROM t) SELECT * FROM t", "both UNION and UNION ALL", "said once")]
    [InlineData("WITH RECURSIVE a(n) AS (SELECT 1 UNION ALL SELECT n FROM b), b(n) AS (SELECT n FROM a) SELECT * FROM a", "a reads b, which is defined after it", "")]
    [InlineData("WITH up(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM up WHERE n < 5) SELECT * FROM up", "up reads itself", "WITH RECURSIVE")]
    [InlineData("SELECT g, (WITH RECURSIVE r(n) AS (SELECT g UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT count(*) FROM r) FROM t", "reads a column of the query around it", "")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT m FROM (WITH RECURSIVE u(m) AS (SELECT n FROM t UNION ALL SELECT m + 10 FROM u WHERE m < 20) SELECT m FROM u) WHERE m < 5) SELECT * FROM t", "reads the rows of the one around it", "")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n, n FROM t) SELECT * FROM t", "gives 2 columns, the first 1", "")]
    [InlineData("WITH RECURSIVE t(n, m) AS (SELECT 1 UNION ALL SELECT n FROM t) SELECT * FROM t", "names 2 columns", "")]
    public void WhatIsNoRecursion_IsRefused_SayingWhatToWrite(string sql, string reason, string hint)
    {
        string message = Assert.Throws<SqlException>(() => Rows(sql)).Message;
        Assert.Contains(reason, message);
        Assert.Contains(hint, message);
    }

    /// <summary>A limit ends a recursion without an end, soon: no rows are held back for more to come.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ALimit_EndsWhatHasNoEnd(int threads)
    {
        Assert.Equal([1, 2, 3, 4, 5], Rows("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t) SELECT * FROM t LIMIT 5", threads).Select(static r => Convert.ToInt32(r[0])));
        Assert.Equal(1, Convert.ToInt32(Assert.Single(Rows("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t) SELECT count(*) FROM (SELECT * FROM t WHERE n % 1000 = 0 LIMIT 1)", threads))[0]));
    }

    /// <summary>What a step reads beside the rows of the last round is read once, whatever the rounds: on either side of a join, by several joins, and by itself. A table the step's rows are made of anew is read again.</summary>
    [Theory]
    [InlineData("SELECT c, d + 1 FROM r JOIN edges ON p = n WHERE d < 40", 1)]
    [InlineData("SELECT c, d + 1 FROM edges JOIN r ON p = n WHERE d < 40", 1)]
    [InlineData("SELECT c, d + 1 FROM r LEFT JOIN edges ON p = n WHERE d < 40", 1)]
    [InlineData("SELECT n + 1, d + 1 FROM r WHERE d < 40 AND n IN (SELECT p FROM edges)", 1)]
    [InlineData("SELECT n + 1, d + 1 FROM r WHERE d < 40 AND n NOT IN (SELECT c FROM edges WHERE c < 0)", 2)] // whether a null is among them, and which they are
    [InlineData("SELECT n + 1, d + 1 FROM r CROSS JOIN (SELECT max(c) AS m FROM edges) e WHERE d < 40", 1)]
    public void ATable_IsReadOnce(string step, int times)
    {
        RecordBatch batch = new(new Schema([new("p", Int64Type.Default, true), new("c", Int64Type.Default, true)], null),
            [new Int64Array.Builder().AppendRange(Enumerable.Range(0, 1000).Select(static i => (long)i)).Build(), new Int64Array.Builder().AppendRange(Enumerable.Range(1, 1000).Select(static i => (long)i)).Build()], 1000);
        foreach (int threads in (int[])[1, 4])
        {
            Counted edges = new(new MemoryBatchSource("edges", batch.Schema, [batch]));
            SqlCatalog catalog = new();
            catalog.Register("edges", edges);
            Assert.Equal([41L, 40L], Assert.Single(Rows(catalog, $"WITH RECURSIVE r(n, d) AS (SELECT 1::BIGINT, 0 UNION ALL {step}) SELECT count(*), max(d) FROM r", threads)).Select(Convert.ToInt64));
            Assert.Equal(times, edges.Reads.Count);
        }
    }

    [Fact]
    public async Task OnePlan_RunsManyTimesAtOnce()
    {
        var (plan, sources, inOrder) = SqlFrontend.Plan(tables.Catalog, new MemoryBatchSourceTests.Backend(), $"WITH RECURSIVE {Tree}, t(id) AS (SELECT 1 UNION SELECT c FROM t JOIN e ON p = id) SELECT count(*), sum(id) FROM t");
        CompiledQuery query = CompiledQuery.Create(plan, sources, new(Threads: 2), inOrder);
        object?[][] rows = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(() => Assert.Single(Rows(query)))));
        Assert.All(rows, static r => Assert.Equal((20000L, 200010000m), (Convert.ToInt64(r[0]), Convert.ToDecimal(r[1]))));
    }
}

/// <summary>Recursions made to run away: each ends in an error of ours, soon, and leaves no memory behind; none in a stack that overflows, or a process the system ends.</summary>
[Collection(nameof(MemoryTests))]
public sealed class RunawayRecursionTests(SqlFunctionTests.SqlData tables) : IClassFixture<SqlFunctionTests.SqlData>
{
    private const long Most = 192L << 20;

    private static T Limited<T>(Func<T> run)
    {
        long most = HeldValues.MostBytes, before = NativeMemoryLedger.Bytes;
        try
        {
            HeldValues.MostBytes = before + Most;
            NativeMemoryLedger.ResetPeak();
            return run();
        }
        finally
        {
            HeldValues.MostBytes = most;
            Assert.True(NativeMemoryLedger.Peak - before < 3 * Most, $"held {(NativeMemoryLedger.Peak - before) >> 20} MiB");
            Assert.Equal(before, NativeMemoryLedger.Bytes);
        }
    }

    [Theory]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT a.n + 1 FROM t a, t b UNION ALL SELECT n FROM t) SELECT count(*) FROM t")] // more and more rows a round
    [InlineData("WITH RECURSIVE t(n) AS (SELECT x FROM range(3000) r(x) UNION ALL SELECT a.n FROM t a, t b, t c) SELECT count(*) FROM t")] // of one round alone
    [InlineData("WITH RECURSIVE t(n) AS (SELECT x FROM range(20000) r(x) UNION ALL SELECT x FROM t, range(1000000) r(x)) SELECT count(*) FROM t")]
    [InlineData("WITH RECURSIVE t(n) AS (SELECT x FROM range(3000) r(x) UNION SELECT a.n * 3000 + b.n FROM t a, t b) SELECT count(*) FROM t")] // rows remembered
    [InlineData("WITH RECURSIVE t(n) AS (SELECT x FROM range(100000) r(x) UNION ALL SELECT n + 1 FROM t) SELECT * FROM t ORDER BY n")] // held behind it
    [InlineData("WITH RECURSIVE t(s) AS (SELECT 'ab' UNION ALL SELECT s || s FROM t) SELECT max(length(s)) FROM t")] // one text, twice as long each round
    [InlineData("WITH RECURSIVE t(s) AS (SELECT 'ab' || x::VARCHAR FROM range(5000) r(x) UNION ALL SELECT s || s FROM t) SELECT max(length(s)) FROM t")]
    [InlineData("WITH RECURSIVE t(s) AS (SELECT 'ab' UNION ALL SELECT repeat(s, 1000) FROM t) SELECT max(length(s)) FROM t")]
    [InlineData("WITH RECURSIVE t(l) AS (SELECT [1, 2] UNION ALL SELECT list_concat(l, l) FROM t) SELECT max(len(l)) FROM t")]
    public void MemoryWithoutEnd_IsAnErrorOfOurs(string sql)
    {
        foreach (int threads in (int[])[1, 4])
        {
            string message = Limited(() => Assert.Throws<NotSupportedException>(() => RecursiveQueryTests.Rows(tables.Catalog, sql, threads)).Message);
            Assert.StartsWith("The recursive query t has found ", message);
            Assert.Contains("LIMIT", message);
            Assert.True(message.Length < 1000, message);
        }
    }

    /// <summary>The rows in a list of the caller's, on the managed heap: counted too.</summary>
    [Fact]
    public void AListWithoutEnd_IsAnErrorOfOurs()
    {
        var (plan, sources, inOrder) = SqlFrontend.Plan(tables.Catalog, new MemoryBatchSourceTests.Backend(), "WITH RECURSIVE t(n) AS (SELECT x FROM range(50000) r(x) UNION ALL SELECT n + 1 FROM t) SELECT n FROM t");
        string message = Limited(() => Assert.Throws<NotSupportedException>(() =>
        {
            List<long> all = [];
            using IBatchStream rows = CompiledQuery.Create(plan, sources, new(Threads: 2), inOrder).Execute();
            while (rows.ReadNextRecordBatch() is { } batch)
            {
                using (batch) all.AddRange(((Int64Array)batch.Column(0)).Values);
            }
        }).Message);
        Assert.StartsWith("The recursive query t has found ", message);
    }

    /// <summary>One that holds little and never ends, as deep in rounds as it gets, stops where its reader says so.</summary>
    [Theory]
    [InlineData(1, "WITH RECURSIVE t(n) AS (SELECT 1::BIGINT UNION ALL SELECT n + 1 FROM t) SELECT count(*) FROM t")]
    [InlineData(4, "WITH RECURSIVE t(n) AS (SELECT 1::BIGINT UNION ALL SELECT n + 1 FROM t) SELECT count(*) FROM t")]
    [InlineData(4, "WITH RECURSIVE t(n) AS (SELECT x FROM range(3000) r(x) UNION ALL SELECT a.n FROM t a, t b, t c WHERE a.n + b.n + c.n < 0) SELECT count(*) FROM t")] // one round of 27 billion
    public async Task ACancelledOne_Stops(int threads, string sql)
    {
        var (plan, sources, inOrder) = SqlFrontend.Plan(tables.Catalog, new MemoryBatchSourceTests.Backend(), sql);
        long before = NativeMemoryLedger.Bytes;
        using CancellationTokenSource stop = new(TimeSpan.FromMilliseconds(400));
        using (IBatchStream rows = CompiledQuery.Create(plan, sources, new(Threads: threads), inOrder).Execute())
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await rows.ReadNextRecordBatchAsync(stop.Token));
        }
        Assert.Equal(before, NativeMemoryLedger.Bytes);
    }

    /// <summary>Texts whose parts hang on one another by the thousand are refused where the stack would not hold them, a small one's too: a stack that overflows ends the process, and no one can catch that.</summary>
    [Theory]
    [InlineData("conditions")]
    [InlineData("sums")]
    [InlineData("sets")]
    [InlineData("chain")]
    [InlineData("cases")]
    [InlineData("parentheses")]
    public void WhatIsTooDeepForTheStack_IsRefused(string kind)
    {
        static string Repeated(int count, Func<int, string> part) => string.Concat(Enumerable.Range(0, count).Select(part));
        string sql = kind switch
        {
            "conditions" => $"WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5{Repeated(100_000, static i => $" AND n <> {i + 10}")}) SELECT * FROM t",
            "sums" => $"WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n{Repeated(100_000, static _ => " + 1")} FROM t WHERE n < 5) SELECT * FROM t",
            "sets" => $"WITH RECURSIVE t(n) AS (SELECT 1{Repeated(50_000, static i => $" {(i % 2 == 0 ? "EXCEPT" : "INTERSECT")} SELECT {i + 2}{(i % 2 == 0 ? "" : " UNION SELECT 1")}")} UNION ALL SELECT n FROM t WHERE n > 1) SELECT * FROM t",
            "cases" => $"WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT CASE{Repeated(30_000, static i => $" WHEN n = {i} THEN {i + 1}")} END FROM t WHERE n < 5) SELECT * FROM t",
            "chain" => $"WITH RECURSIVE c0(n) AS (SELECT 1){Repeated(300, static i => $", c{i + 1}(n) AS (SELECT n FROM c{i} UNION ALL SELECT n + 1 FROM c{i + 1} WHERE n < 0)")} SELECT * FROM c300",
            _ => $"WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT {new string('(', 100_000)}n{new string(')', 100_000)} FROM t) SELECT * FROM t",
        };
        Exception? told = null;
        Thread small = new(() => told = Record.Exception(() => RecursiveQueryTests.Rows(tables.Catalog, sql, 2)), maxStackSize: 512 << 10);
        small.Start();
        small.Join();
        Assert.True(told is NotSupportedException or SqlException, told?.ToString());
        Assert.True(told!.Message.Length < 1000);
        Assert.Contains("deep", told.Message);
    }

    /// <summary>What a large stack holds runs, whatever the caller's: the parts of a recursion are planned as the query is compiled.</summary>
    [Fact]
    public void WhatALargeStackHolds_Runs()
    {
        string sql = $"WITH RECURSIVE t(n) AS (SELECT 1{string.Concat(Enumerable.Range(2, 400).Select(static i => $" EXCEPT SELECT {i}"))} UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT count(*) FROM t";
        List<object?[]>? rows = null;
        Exception? told = null;
        Thread small = new(() => told = Record.Exception(() => rows = RecursiveQueryTests.Rows(tables.Catalog, sql, 2)), maxStackSize: 512 << 10);
        small.Start();
        small.Join();
        Assert.Null(told);
        Assert.Equal(3L, Convert.ToInt64(Assert.Single(rows!)[0]));
    }

    /// <summary>
    /// Texts made to be dear to read: what is told of them, or their rows, comes in time that grows with the text and no faster. (A recursion in the step of another is bound again with it: twice as often a
    /// level, were it not bounded.)
    /// </summary>
    [Fact]
    public void ATextMadeToBeDear_IsReadOrRefusedSoon()
    {
        long begun = System.Diagnostics.Stopwatch.GetTimestamp();
        // Deep in one another, each column wider than its first part's, so that each is bound again.
        static string Nested(int depth) => depth == 0 ? "SELECT 1 AS n" : $"SELECT max(n) AS n FROM (WITH RECURSIVE t{depth}(n) AS (SELECT 1 UNION ALL SELECT n * 3000000000 FROM (SELECT n FROM t{depth} WHERE n < 1) CROSS JOIN ({Nested(depth - 1)}) x(y)) SELECT n FROM t{depth})";
        Told(Nested(6));
        Told(Nested(12));
        // Many parts, all of which read it; one that is wrong the last.
        string parts = string.Concat(Enumerable.Range(0, 1000).Select(static i => $" UNION ALL SELECT n + {i} FROM t WHERE n < 0"));
        Assert.Single(RecursiveQueryTests.Rows(tables.Catalog, $"WITH RECURSIVE t(n) AS (SELECT 1{parts}) SELECT * FROM t", 1));
        Assert.Contains("Unknown column m", Assert.Throws<SqlException>(() => RecursiveQueryTests.Rows(tables.Catalog, $"WITH RECURSIVE t(n) AS (SELECT 1{parts} UNION ALL SELECT m FROM t) SELECT * FROM t", 1)).Message);
        // Many columns, each with more places than it may have: the first is told.
        string columns = string.Join(", ", Enumerable.Range(0, 2000).Select(static i => $"c{i}"));
        string wider = string.Join(", ", Enumerable.Range(0, 2000).Select(static i => $"c{i} * 1.5"));
        string message = Assert.Throws<SqlException>(() => RecursiveQueryTests.Rows(tables.Catalog, $"WITH RECURSIVE t({columns}) AS (SELECT {string.Join(", ", Enumerable.Repeat("1", 2000))} UNION ALL SELECT {wider} FROM t) SELECT * FROM t", 1)).Message;
        Assert.Contains("Column c0 of t", message);
        // Many recursions beside each other, and an error at the end of a text of one line: the message shows its place, not the line.
        string many = string.Join(", ", Enumerable.Range(0, 2000).Select(static i => $"c{i}(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c{i} WHERE n < 2)"));
        Assert.True(Assert.Throws<SqlException>(() => RecursiveQueryTests.Rows(tables.Catalog, $"WITH RECURSIVE {many} SELECT * FROM none", 1)).Message.Length < 1000);
        Assert.True(Assert.Throws<SqlException>(() => RecursiveQueryTests.Rows(tables.Catalog, $"WITH RECURSIVE t(s) AS (SELECT '{new string('x', 5_000_000)}' UNION ALL SELECT s + 1 FROM t) SELECT * FROM t", 1)).Message.Length < 1000);
        // An error deep within queries in FROM: each around it could look whether LATERAL were missing, by binding all in it again.
        string within = string.Concat(Enumerable.Range(0, 60).Select(static i => $"SELECT 1 AS a FROM (SELECT 1 AS b{i}) q{i} CROSS JOIN ("));
        Assert.Contains("Unknown column nope", Assert.Throws<SqlException>(() => RecursiveQueryTests.Rows(tables.Catalog,
            $"WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n FROM t CROSS JOIN ({within}SELECT nope{string.Concat(Enumerable.Range(0, 60).Select(static i => $") w{i}"))}) z) SELECT * FROM t", 1)).Message);
        // Forms that write an operand twice, within one another: twice as large a level. What can be told apart is; the rest is refused.
        Assert.Equal(new string('b', 151)[1..].Insert(0, "a"), Assert.Single(RecursiveQueryTests.Rows(tables.Catalog, $"SELECT s{string.Concat(Enumerable.Repeat(" || 'b'", 150))} AS s FROM (VALUES ('a')) v(s)", 1))[0]);
        string columnsTwice = string.Concat(Enumerable.Repeat("SELECT nullif(n, 3) + n - n AS n FROM (", 40)) + "SELECT * FROM (VALUES (1)) v(n)" + string.Concat(Enumerable.Range(0, 40).Select(static i => $") q{i}"));
        Assert.Equal(1L, Convert.ToInt64(Assert.Single(RecursiveQueryTests.Rows(tables.Catalog, columnsTwice, 1))[0]));
        string nullifs = string.Concat(Enumerable.Repeat("nullif(", 60)) + "n" + string.Concat(Enumerable.Range(0, 60).Select(static i => $", {i + 5})"));
        Assert.Contains("too large", Assert.Throws<SqlException>(() => RecursiveQueryTests.Rows(tables.Catalog, $"WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT {nullifs} FROM t WHERE n < 0) SELECT * FROM t", 1)).Message);
        TimeSpan took = System.Diagnostics.Stopwatch.GetElapsedTime(begun);
        Assert.True(took < TimeSpan.FromSeconds(30), $"took {took}");

        // Its rows, or the refusal. (Every part between the levels is short.)
        void Told(string sql)
        {
            try
            {
                RecursiveQueryTests.Rows(tables.Catalog, sql, 1);
            }
            catch (SqlException e)
            {
                Assert.True(e.Message.Length < 100_000);
            }
        }
    }
}
