using System.Collections.Concurrent;
using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.Parquet;

namespace Inazuma.Tests;

/// <summary>The first few rows of files by some columns, the others read of these rows alone (<see cref="LateColumns"/>): the rows are those of the same query without.</summary>
public sealed class LateColumnsTests : IDisposable
{
    private const int Files = 3, RowsOfFile = 3000, Group = 200;

    private readonly string _directory = Directory.CreateTempSubdirectory("inazuma-late-columns").FullName;

    public LateColumnsTests()
    {
        Random random = new(31);
        for (int f = 0; f < Files; f++)
        {
            string folder = Directory.CreateDirectory(Path.Combine(_directory, $"folder={f * 10}")).FullName;
            Wide[] rows = [.. Enumerable.Range(0, RowsOfFile).Select(i => new Wide(f * RowsOfFile + i, random.Next(300), random.Next(9) == 0 ? null : $"text {random.Next(500)} of a length that is no view's own",
                (decimal)random.Next(100_000) / 100, new(random.Next(50), $"in {i % 7}"), [.. Enumerable.Range(0, i % 4)], DateTime.UnixEpoch.AddMinutes(random.Next(100_000))))];
            using ArrowRowBuilder<Wide> builder = new();
            builder.AppendRange(rows);
            using var batch = builder.ExportBatch();
            ParquetWriter.Write(Path.Combine(folder, "a.parquet"), batch.Schema, [batch], new ParquetWriteOptions { RowGroupRows = Group });
        }
    }

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private sealed record Inner(int A, string B);

    private sealed record Wide(long Id, int K, string? Text, decimal Price, Inner Part, int[] Items, DateTime At);

    private ParquetBatchSource Table(ParquetDatasetOptions? options = null) => new("t", ParquetDataset.Open(_directory, options));

    private static (LogicalPlan Plan, SourceBinding[] Sources, int[] InOrder) Planned(string sql, IBatchSource table)
    {
        SqlCatalog catalog = new();
        catalog.Register("t", table);
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        return (plan, [.. sources], [.. inOrder]);
    }

    private static bool Applies(string sql, IBatchSource table)
    {
        var (plan, sources, inOrder) = Planned(sql, table);
        return LateColumns.Of(plan, sources, inOrder, EngineOptions.Default) is not null;
    }

    private static List<string> Run(string sql, IBatchSource table, int threads, bool late)
    {
        var (plan, sources, inOrder) = Planned(sql, table);
        using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(BlockRows: 256, MorselRows: 1024, Threads: threads) { LateColumns = late }, inOrder).Execute();
        return [.. Tables.Rows(stream).Select(static r => string.Join("|", r.Select(Said)))];

        static string? Said(object? value) => value is System.Collections.IEnumerable items and not string ? $"[{string.Join(",", items.Cast<object?>().Select(Said))}]" : Convert.ToString(value, CultureInfo.InvariantCulture);
    }

    [Theory]
    [InlineData("SELECT * FROM t ORDER BY K LIMIT 6")] // of many ties the first ones of the table
    [InlineData("SELECT * FROM t ORDER BY K DESC, At LIMIT 4 OFFSET 5")]
    [InlineData("SELECT Text, Price FROM t WHERE K > 250 ORDER BY At LIMIT 5")]
    [InlineData("SELECT Id, Items, Part FROM t WHERE Text LIKE '%7%' ORDER BY Text, At LIMIT 7")]
    [InlineData("SELECT t.Part.B AS b, Text, Items FROM t ORDER BY K LIMIT 3")]
    [InlineData("SELECT folder, Text, Id FROM t WHERE folder > 0 ORDER BY K, Id DESC LIMIT 5")]
    [InlineData("SELECT q.x + 1 AS y, q.s, q.p FROM (SELECT Id AS x, Text AS s, K AS k, Price AS p FROM t WHERE K < 200) q ORDER BY q.k LIMIT 5")]
    [InlineData("SELECT Id, Text, Price FROM t WHERE K = 1000 ORDER BY At LIMIT 5")] // none
    [InlineData("SELECT Text, Price, upper(Text) AS u FROM t ORDER BY K + 1 LIMIT 5")]
    [InlineData("SELECT K, length(Text) AS l, Id FROM t ORDER BY l, K LIMIT 5")]
    public void TheRows_AreTheSame(string sql)
    {
        ParquetBatchSource table = Table();
        Assert.True(Applies(sql, table));
        foreach (int threads in (int[])[1, 4]) Assert.Equal(Run(sql, table, threads, late: false), Run(sql, table, threads, late: true));
    }

    [Theory]
    [InlineData("SELECT K, At FROM t ORDER BY K, At LIMIT 5")] // nothing is late
    [InlineData("SELECT * FROM t ORDER BY K LIMIT 1000")] // more rows than pieces
    [InlineData("SELECT * FROM t LIMIT 5")]
    [InlineData("SELECT Text, random() AS r FROM t ORDER BY K LIMIT 5")] // a value of each row
    [InlineData("SELECT Text, CAST(Text AS INTEGER) AS i FROM t ORDER BY K LIMIT 5")] // fails for whatever row has none
    [InlineData("SELECT K, count(*) AS n FROM t GROUP BY K ORDER BY n LIMIT 5")]
    public void OtherPlans_AreLeft(string sql) => Assert.False(Applies(sql, Table()));

    [Fact]
    public void FilesOfRowsChosen_AreLeft()
    {
        ParquetDataset all = ParquetDataset.Open(_directory);
        using ParquetDataset some = ParquetDataset.Open(all.Files.Select(static f => f with { Rows = RowRanges.All(1000) }));
        Assert.False(Applies("SELECT * FROM t ORDER BY K LIMIT 6", new ParquetBatchSource("t", some)));
    }

    [Fact]
    public void DictionariesOfTheFiles_AreRead()
    {
        // As pandas' categories are written: the column comes as a dictionary, one of each batch.
        string path = Path.Combine(_directory, "words.parquet");
        Random random = new(5);
        StringArray words = new StringArray.Builder().AppendRange(Enumerable.Range(0, 40).Select(static i => $"a word of some length, number {i}")).Build(PooledArrowAllocator.Instance);
        Int32Array keys = new Int32Array.Builder().AppendRange(Enumerable.Range(0, 4000).Select(_ => random.Next(40))).Build(PooledArrowAllocator.Instance);
        Int32Array ks = new Int32Array.Builder().AppendRange(Enumerable.Range(0, 4000).Select(_ => random.Next(1000))).Build(PooledArrowAllocator.Instance);
        DictionaryType type = new(Int32Type.Default, StringType.Default, false);
        Schema schema = new([new Field("K", Int32Type.Default, false), new Field("Word", type, true)], null);
        using (RecordBatch batch = new(schema, [ks, new DictionaryArray(type, keys, words)], 4000)) ParquetWriter.Write(path, schema, [batch], new ParquetWriteOptions { RowGroupRows = Group });
        ParquetBatchSource table = new("t", ParquetDataset.Open(path));
        const string sql = "SELECT * FROM t ORDER BY K LIMIT 5";
        Assert.True(Applies(sql, table));
        Assert.Equal(Run(sql, table, 4, late: false), Run(sql, table, 4, late: true));
    }

    [Fact]
    public void ACompiledQuery_RunsAgain()
    {
        var (plan, sources, inOrder) = Planned("SELECT * FROM t ORDER BY K LIMIT 6", Table());
        CompiledQuery query = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 4), inOrder);
        ConcurrentBag<int> counts = [];
        Parallel.For(0, 4, _ =>
        {
            using IBatchStream stream = query.Execute();
            counts.Add(Tables.Rows(stream).Count());
        });
        Assert.Equal([6, 6, 6, 6], counts);
    }
}
