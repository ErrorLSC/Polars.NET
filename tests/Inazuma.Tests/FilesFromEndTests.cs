using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;
using Microsoft.FSharp.Collections;

namespace Inazuma.Tests;

/// <summary>The last rows of ORC, IPC and JSON files, behind a filter: read from the files' end, few of them read, and those of the same rows in memory.</summary>
public sealed class FilesFromEndTests : IDisposable
{
    private const int Count = 20_000;

    private readonly string _directory = Directory.CreateTempSubdirectory("inazuma-from-end").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static List<object?[]> Run(LogicalPlan plan, IBatchSource source, int threads)
    {
        using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new EngineOptions(BlockRows: 256, MorselRows: 1024, Threads: threads)).Execute();
        return Tables.Rows(stream);
    }

    [Theory]
    [InlineData("orc")]
    [InlineData("ipc")]
    [InlineData("json")]
    [InlineData("json.gz")]
    public void TheLastRows_AreReadFromTheEnd(string format)
    {
        Random random = new(5);
        List<RecordBatch> batches = [];
        foreach (Row[] some in Enumerable.Range(0, Count).Select(i => Tables.Random(random, 0.1) with { L = i % 10, D = i + 0.5 }).ToArray().Chunk(1000))
        {
            using ArrowRowBuilder<Row> builder = new();
            builder.AppendRange(some);
            batches.Add(builder.ExportBatch());
        }
        try
        {
            string[] read = ["L", "T", "D"];
            Schema schema = new([.. read.Select(n => batches[0].Schema.GetFieldByName(n))], null);
            RecordBatch[] rows = [.. batches.Select(b => new RecordBatch(schema, [.. read.Select(b.Column)], b.Length))];
            foreach (var (f, some) in rows.Chunk(7).Index())
            {
                string path = Path.Combine(_directory, $"{f}.{format}");
                switch (format)
                {
                    case "orc":
                        using (OrcWriter orc = OrcWriter.Create(File.Create(path), schema, new() { StripeBytes = 32 << 10 }))
                        {
                            foreach (RecordBatch batch in some) orc.Write(batch);
                            orc.Complete();
                        }
                        break;
                    case "ipc":
                        IpcWriter.Write(path, schema, some);
                        break;
                    default:
                        using (Stream file = File.Create(path), text = format == "json" ? file : new System.IO.Compression.GZipStream(file, System.IO.Compression.CompressionLevel.Fastest)) JsonWriter.Write(text, schema, some);
                        break;
                }
            }
            using IDisposable dataset = format switch { "orc" => OrcDataset.Open(_directory), "ipc" => IpcDataset.Open(_directory), _ => JsonDataset.Open(_directory) };
            ReaderBatchSource files = dataset switch { OrcDataset orc => ReaderBatchSource.Of("rows", orc), IpcDataset ipc => ReaderBatchSource.Of("rows", ipc), JsonDataset json => ReaderBatchSource.Of("rows", json), _ => throw new InvalidOperationException() };
            bool fromEnd = format != "json.gz";
            Assert.Equal(fromEnd, files.ReadsFromEnd);
            MemoryBatchSource memory = new("rows", schema, rows);
            LogicalPlan scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), files.Schema);
            LogicalPlan some7 = LogicalPlan.NewFilter(scan, ScalarExpr.NewBinary(BinaryOp.Eq, Col("L"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(7))));
            foreach (var (plan, most) in ((LogicalPlan, long)[])
            [
                (LogicalPlan.NewLimit(some7, -10, 10), 10),
                (LogicalPlan.NewLimit(some7, -300, 100), Count),
                (LogicalPlan.NewLimit(LogicalPlan.NewReverse(some7), 0, 10), Count),
                (LogicalPlan.NewReverse(scan), Count),
                (LogicalPlan.NewLimit(some7, -9000, 9000), Count),
            ])
            {
                foreach (int threads in (int[])[1, 4])
                {
                    Counted counted = new(files);
                    List<object?[]> expected = Run(plan, memory, threads), got = Run(plan, counted, threads);
                    Assert.Equal(expected.Count, got.Count);
                    foreach (var (e, g) in expected.Zip(got)) Assert.Equal(e, g);
                    Assert.Equal(fromEnd, counted.Reads.Single().FromEnd);
                    if (fromEnd) Assert.InRange(counted.Rows, 1, most);
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }
}
