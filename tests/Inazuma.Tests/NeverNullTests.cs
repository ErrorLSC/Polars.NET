using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Data.Building;

namespace Inazuma.Tests;

/// <summary>Samidare's <c>NeverNull</c>, which columns of a query are never null, and NOT IN, which is an anti join by it.</summary>
public sealed class NeverNullTests : IDisposable
{
    private sealed record T(int A, int? B, string S);

    private sealed record U(int X, int? Y);

    private readonly List<RecordBatch> _batches = [];
    private readonly SqlCatalog _catalog = new();

    public NeverNullTests()
    {
        Add<T>("t", [new(0, 1, "a"), new(1, null, "b"), new(2, 0, null!), new(3, 5, "a")]);
        Add<U>("u", [new(1, 1), new(3, null), new(3, 7)]);
        Add<U>("none", []);

        void Add<TRow>(string name, TRow[] rows)
        {
            using ArrowRowBuilder<TRow> builder = new();
            builder.AppendRange(rows);
            RecordBatch batch = builder.ExportBatch();
            _batches.Add(batch);
            _catalog.Register(name, new MemoryBatchSource(name, batch.Schema, [batch]));
        }
    }

    public void Dispose()
    {
        foreach (RecordBatch batch in _batches) batch.Dispose();
    }

    private LogicalPlan PlanOf(string sql)
    {
        var (plan, _, _) = SqlFrontend.Plan(_catalog, new MemoryBatchSourceTests.Backend(), sql);
        return plan;
    }

    private List<object?[]> Rows(string sql) => SqlFunctionTests.Rows(_catalog, sql);

    /// <summary>The columns that are said never to be null: those named with an n. No row has a null in one.</summary>
    [Theory]
    // A string of a row in memory may be null, whatever C# declares.
    [InlineData("SELECT A AS n1, B AS x1, S AS x2 FROM t")]
    [InlineData("SELECT A + 1 AS n1, A < 2 AS n2, A::BIGINT AS n3, B IS NULL AS n4, COALESCE(B, A) AS n5, A + B AS x1, A // A AS x2, A % A AS x3, NULLIF(A, 1) AS x4 FROM t")]
    [InlineData("SELECT CASE WHEN B > 0 THEN A ELSE 0 END AS n1, CASE WHEN A > 0 THEN A END AS x1, CASE WHEN A > 0 THEN B ELSE A END AS x2, B = 1 OR A < 5 AS x3 FROM t")]
    // A filter leaves the rows its comparisons have a value for; an OR says nothing.
    [InlineData("SELECT B AS n1, S AS x1 FROM t WHERE B > 0 AND (S = 'a' OR A > 0)")]
    [InlineData("SELECT S AS n1 FROM t WHERE S IS NOT NULL")]
    // The side of a join that may be missing; keys that match.
    [InlineData("SELECT A AS n1, X AS x1 FROM t LEFT JOIN u ON A = X")]
    [InlineData("SELECT A AS x1, X AS x2 FROM t FULL JOIN u ON A = X")]
    [InlineData("SELECT X AS x1, A AS n1 FROM u RIGHT JOIN t ON A = X")]
    [InlineData("SELECT A AS n1, B AS n2, Y AS n3, S AS x1 FROM t JOIN u ON B = Y")]
    [InlineData("SELECT q.x AS x1 FROM t LEFT JOIN (SELECT X AS x, count(*) AS n FROM u GROUP BY X) q ON A = q.x")]
    // Groups: each has a row; all rows together may be none.
    [InlineData("SELECT A % 2 AS x1, A AS n1, count(B) AS n2, max(A) AS n3, avg(A) AS n4, max(B) AS x2, sum(B) AS x3, max(A) FILTER (WHERE B > 0) AS x4 FROM t GROUP BY A")]
    [InlineData("SELECT count(Y) AS n1, count(*) AS n2, max(X) AS x1, sum(X) AS x2 FROM none")]
    [InlineData("SELECT A AS x1, count(*) AS x2 FROM t GROUP BY ROLLUP (A)")]
    [InlineData("SELECT A AS n1, B AS x1 FROM t UNION ALL SELECT X, X FROM u")]
    [InlineData("SELECT A AS x1, A AS n1 FROM t UNION ALL SELECT Y, X FROM u")]
    [InlineData("SELECT A AS n1, (SELECT max(X) FROM u WHERE X = A) AS x1 FROM t")]
    [InlineData("SELECT lag(A) OVER (ORDER BY A) AS x1, A AS n1 FROM t")]
    public void Columns_AreNeverNull_WhereThatIsProven(string sql)
    {
        LogicalPlan plan = PlanOf(sql);
        string[] names = [.. IrOps.InferSchema(plan).Fields.Select(static f => f.Name)];
        Assert.Equal(names.Where(static n => n[0] == 'n').Order(), new NeverNull().Columns(plan).Order());
        List<object?[]> rows = Rows(sql);
        Assert.NotEmpty(rows);
        for (int c = 0; c < names.Length; c++) Assert.True(names[c][0] == 'x' || rows.TrueForAll(r => r[c] is not null), names[c]);
    }

    /// <summary>NOT IN is an anti join alone where neither side has a null, and has SQL's rows where one may.</summary>
    [Theory]
    [InlineData("SELECT A FROM t WHERE A NOT IN (SELECT X FROM u) ORDER BY 1", true, "0,2")]
    [InlineData("SELECT A FROM t WHERE A NOT IN (SELECT X FROM none) ORDER BY 1", true, "0,1,2,3")]
    [InlineData("SELECT A FROM t WHERE B NOT IN (SELECT X FROM u) ORDER BY 1", false, "2,3")]
    [InlineData("SELECT A FROM t WHERE B IS NOT NULL AND B NOT IN (SELECT X FROM u) ORDER BY 1", true, "2,3")]
    [InlineData("SELECT A FROM t WHERE A NOT IN (SELECT Y FROM u) ORDER BY 1", false, "")]
    [InlineData("SELECT A FROM t WHERE A NOT IN (SELECT Y FROM u WHERE Y IS NOT NULL) ORDER BY 1", true, "0,2,3")]
    [InlineData("SELECT A FROM t WHERE A NOT IN (SELECT X FROM u WHERE Y = B) ORDER BY 1", true, "0,1,2,3")]
    public void NotIn_IsAnAntiJoin_WhereNeitherSideHasNulls(string sql, bool anti, string expected)
    {
        LogicalPlan plan = PlanOf(sql);
        string shown = IrOps.Format(plan);
        Assert.True(anti == (shown.Contains("how=Anti") && !shown.Contains("how=Left") && !shown.Contains("how=Cross")), shown);
        Assert.Equal(expected, string.Join(',', Rows(sql).Select(static r => r[0])));
    }
}
