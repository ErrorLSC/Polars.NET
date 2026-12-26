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
    /// <summary>
    /// What the engine has no kernel for yet, as the queries spell it: the median and quantiles, numbers as text and
    /// text as numbers, maps.
    /// </summary>
    private static readonly string[] Refused = ["median(", "quantile_", "percentile_", "AS VARCHAR)", "::VARCHAR", "MAP {"];

    /// <summary>How the engine names those in the parts of a plan it does not run: a refusal for anything else is a failure.</summary>
    private static readonly string[] RefusedParts = ["Median(", "Quantile", "AS StringView", "checked_cast(", "map_of("];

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
}
