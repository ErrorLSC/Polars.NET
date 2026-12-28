using System.Globalization;
using System.Text;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;

namespace Inazuma.Tests;

/// <summary>Joins of CSV and IPC files with many keys: the files' readers leave out the rows without a match, and the query's rows are those of the same query without.</summary>
public sealed class KeyTestFilesTests : IDisposable
{
    private const int Count = 20_000;

    private readonly string _directory = Directory.CreateTempSubdirectory("inazuma-key-tests").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private string Write(string name, string text)
    {
        string path = Path.Combine(_directory, name + ".csv");
        File.WriteAllText(path, text);
        return path;
    }

    private static (List<string> Rows, long Read) Run(string sql, IBatchSource big, IBatchSource small, int threads, long keyTestRows)
    {
        Counted counted = new(big);
        SqlCatalog catalog = new();
        catalog.Register("big", counted);
        catalog.Register("small", small);
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: threads, KeyTestRows: keyTestRows), inOrder).Execute();
        return ([.. Tables.Rows(stream).Select(static r => string.Join("|", r.Select(static v => Convert.ToString(v, CultureInfo.InvariantCulture)))).Order(StringComparer.Ordinal)], Interlocked.Read(ref counted.Rows));
    }

    [Theory]
    [InlineData("csv")]
    [InlineData("ipc")]
    public void TheRowsWithoutAMatch_AreLeftOutByTheReader(string format)
    {
        // Keys 0..4999, four rows each, every fiftieth null; the small side has every tenth.
        string bigText = Write("big", string.Concat([new StringBuilder("id,k,name,day,price\n"), .. Enumerable.Range(0, Count).Select(static i =>
            $"{i},{(i % 50 == 0 ? "" : $"{i % 5000}")},name {i % 5000},2024-01-{1 + i % 28:D2},{(i * 0.5).ToString(CultureInfo.InvariantCulture)}\n")]));
        string smallText = Write("small", string.Concat(["key,title\n", .. Enumerable.Range(0, 500).Select(static i => $"{i * 10},name {i * 10}\n")]));
        using CsvDataset bigFile = CsvDataset.Open(bigText), smallFile = CsvDataset.Open(smallText);
        IBatchSource big = ReaderBatchSource.Of("big", bigFile), small = ReaderBatchSource.Of("small", smallFile);
        IpcDataset? copy = null;
        if (format == "ipc")
        {
            string path = Path.Combine(_directory, "big.arrow");
            using CsvDatasetReader reader = bigFile.OpenReader(new CsvReadOptions { BatchSize = 1000 });
            IpcWriter.Write(path, reader.Schema, reader.ReadBatches());
            big = ReaderBatchSource.Of("big", copy = IpcDataset.Open(path));
        }
        using (copy)
        {
            foreach (var (sql, most) in ((string, long)[])
            [
                ("SELECT id, name, day, price, title FROM big JOIN small ON k = key", 1600),
                ("SELECT id, day, price FROM big JOIN small ON name = title", 2000),
                ("SELECT id, day, price FROM big JOIN small ON k = key AND name = title", 1600),
                ("SELECT id, day, price FROM big JOIN small ON k = key WHERE price < 2500", 400),
                ("SELECT id, name FROM big WHERE k IN (SELECT key FROM small)", 1600),
                ("SELECT count(*), sum(price) FROM big JOIN small ON k = key", 1600),
                ("SELECT id, name, title FROM big LEFT JOIN small ON k = key", Count),
            ])
            {
                foreach (int threads in (int[])[1, 4])
                {
                    var (without, all) = Run(sql, big, small, threads, long.MaxValue);
                    var (with, read) = Run(sql, big, small, threads, 0);
                    Assert.NotEmpty(without);
                    Assert.Equal(without, with);
                    Assert.True(read <= most && all >= read && (most == Count || all > read), $"{format}, {threads} threads, {sql}: {read} rows read, {all} without tests");
                }
            }
        }
    }
}
