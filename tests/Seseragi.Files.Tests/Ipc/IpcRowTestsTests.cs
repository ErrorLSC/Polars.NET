using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Ipc;

namespace Seseragi.Files.Tests.Ipc;

/// <summary>
/// Tests of rows beside an IPC reader's filter (<see cref="IpcReadOptions.RowTests"/>): what a read gives with a test is what it gives without one, the rows the
/// test leaves out taken away.
/// </summary>
public sealed class IpcRowTestsTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("seseragi-ipc-tests-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private static readonly Schema s_schema = new([new Field("id", Int64Type.Default, true), new Field("key", Int32Type.Default, true), new Field("name", StringViewType.Default, true),
        new Field("price", DoubleType.Default, true), new Field("note", StringType.Default, true)], null);

    private const int Count = 1000, OfBatch = 90;

    // Every seventh key is null; the last batch is shorter than the others.
    private static List<RecordBatch> Batches()
    {
        List<RecordBatch> batches = [];
        for (int from = 0; from < Count; from += OfBatch)
        {
            int[] rows = [.. Enumerable.Range(from, Math.Min(OfBatch, Count - from))];
            Int32Array.Builder keys = new();
            StringViewArray.Builder names = new();
            StringArray.Builder notes = new();
            foreach (int i in rows)
            {
                if (i % 7 == 6) keys.AppendNull();
                else keys.Append(i * 31 % 100);
                names.Append(i % 5 == 0 ? $"n{i % 13}" : $"a longer name, number {i % 13}");
                notes.Append($"note {i}");
            }
            batches.Add(new RecordBatch(s_schema, [new Int64Array.Builder().AppendRange(rows.Select(static i => (long)i)).Build(), keys.Build(), names.Build(),
                new DoubleArray.Builder().AppendRange(rows.Select(static i => i * 0.25)).Build(), notes.Build()], rows.Length));
        }
        return batches;
    }

    private static byte[] Bytes(bool stream, IIpcCompression compression)
    {
        using MemoryStream to = new();
        IpcWriter.Write(to, s_schema, Batches(), new IpcWriteOptions { Compression = compression, Format = stream ? IpcFormat.Stream : IpcFormat.File });
        return to.ToArray();
    }

    private static List<string?[]> Rows(byte[] bytes, IpcReadOptions options)
    {
        using IpcFile file = IpcFile.Open(bytes);
        using IpcReader reader = file.OpenReader(options);
        return RowMarks.Rows(reader.ReadBatches());
    }

    public static TheoryData<string, bool, bool, int> Ways()
    {
        TheoryData<string, bool, bool, int> ways = [];
        foreach (string way in (string[])["key", "name", "note", "key,name", "none", "all", "one batch"])
        {
            foreach (var (stream, compressed, threads) in ((bool, bool, int)[])[(false, false, 1), (false, true, 4), (true, false, 4), (true, true, 1)]) ways.Add(way, stream, compressed, threads);
        }
        return ways;
    }

    [Theory]
    [MemberData(nameof(Ways))]
    public void WhatATestLeavesOut_IsWhatIsMissing(string way, bool stream, bool compressed, int threads)
    {
        byte[] bytes = Bytes(stream, compressed ? new ZstandardCompression() : NoCompression.Instance);
        string[] tested = way switch { "none" or "all" => ["key"], "one batch" => ["id"], _ => way.Split(',') };
        Func<string?[], bool> kept = way switch
        {
            "none" => static _ => false,
            "all" => static _ => true,
            "one batch" => static v => int.Parse(v[0]!) / OfBatch == 4,
            "note" => static v => v[0]!.EndsWith("17"),
            "name" => static v => v[0]!.Contains('1'),
            _ => static v => v[0] is { } key && int.Parse(key) % 10 == 3,
        };
        ScalarExpr some = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("price"), ScalarExpr.NewLiteral(LiteralValue.NewFloat64(120)));
        ScalarExpr keys = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("key"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(60)));
        foreach (ScalarExpr? filter in (ScalarExpr?[])[null, some, keys])
        {
            foreach (string[]? columns in (string[]?[])[null, [.. tested.Union(["id", "note"])]])
            {
                IpcReadOptions options = new() { Filter = filter, FilterRows = true, Columns = columns, MaxDegreeOfParallelism = threads };
                List<string?[]> without = Rows(bytes, options);
                string[] given = [.. s_schema.FieldsList.Select(static f => f.Name).Where(n => columns?.Contains(n) != false)];
                int[] at = [.. tested.Select(c => System.Array.IndexOf(given, c))];
                RowMarks test = new(s_schema, tested, kept);
                List<string?[]> expected = [.. without.Where(row => kept([.. at.Select(a => row[a])]))];
                Assert.Equal(expected, Rows(bytes, options with { RowTests = [test] }));
                Assert.Equal(without.Count, test.Asked); // of the rows the filter keeps, and no others
                Assert.Equal(expected.Take(5), Rows(bytes, options with { RowTests = [test], MaxRows = 5 }));
                // Rows keep the numbers they have in the file.
                Assert.Equal(Rows(bytes, options with { RowIndexColumn = "row" }).Where(row => kept([.. at.Select(a => row[a + 1])])),
                    Rows(bytes, options with { RowIndexColumn = "row", RowTests = [test] }));
            }
        }
    }

    [Fact]
    public void AStreamReader_AsksToo()
    {
        RowMarks test = new(s_schema, ["key"], static v => v[0] == "3");
        foreach (int threads in (int[])[1, 4])
        {
            using IpcStreamReader reader = IpcStreamReader.Open(new MemoryStream(Bytes(true, NoCompression.Instance)), new IpcReadOptions { FilterRows = true, RowTests = [test], MaxDegreeOfParallelism = threads });
            Assert.Equal(RowMarks.Rows(Batches()).Where(static r => r[1] == "3"), RowMarks.Rows(reader.ReadBatches()));
            // The first rows of those left: the rows of the batches read before them do not count.
            using IpcStreamReader first = IpcStreamReader.Open(new MemoryStream(Bytes(true, NoCompression.Instance)), new IpcReadOptions { FilterRows = true, RowTests = [test], MaxDegreeOfParallelism = threads, MaxRows = 8 });
            Assert.Equal(RowMarks.Rows(Batches()).Where(static r => r[1] == "3").Take(8), RowMarks.Rows(first.ReadBatches()));
        }
    }

    [Fact]
    public void ATestThatCannotBeAnswered_OrSavesNothing_IsNotAsked()
    {
        byte[] bytes = Bytes(false, NoCompression.Instance);
        RowMarks other = new(s_schema, ["key"], static _ => false) { Types = [Int64Type.Default] }, missing = new(s_schema, ["none"], static _ => false), stopped = new(s_schema, ["key"], static _ => false) { Stopped = true },
            key = new(s_schema, ["key"], static _ => false), stopping = new(s_schema, ["key"], static _ => false) { StopsAfter = 2 * OfBatch };
        IpcReadOptions options = new() { FilterRows = true };
        Assert.Equal(Count, Rows(bytes, options with { RowTests = [other, missing, stopped] }).Count);
        Assert.Equal(Count, Rows(bytes, options with { RowTests = [key], Columns = ["key"] }).Count);        // no other column to save
        Assert.Equal(Count, Rows(bytes, options with { RowTests = [key], Columns = ["id", "name"] }).Count); // its column is not read
        Assert.Equal(Count, Rows(bytes, options with { RowTests = [key], FilterRows = false }).Count);
        Assert.Empty(Rows(bytes, options with { RowTests = [stopped, new RowMarks(s_schema, ["key"], static _ => false)] })); // one that stopped beside one that asks
        Assert.Equal([0L, 0, 0, 0], [other.Asked, missing.Asked, stopped.Asked, key.Asked]);
        Assert.Equal(Count - 2 * OfBatch, Rows(bytes, options with { RowTests = [stopping], MaxDegreeOfParallelism = 1 }).Count);
    }

    [Fact]
    public void ADataset_AsksOfItsFilesColumns_NotOfThoseOfThePath()
    {
        foreach (int part in (int[])[1, 2])
        {
            Directory.CreateDirectory(Path.Combine(_root, $"key={part}"));
            IpcWriter.Write(Path.Combine(_root, $"key={part}", "a.arrow"), s_schema, Batches());
        }
        using IpcDataset dataset = IpcDataset.Open(_root);
        foreach (int threads in (int[])[1, 4])
        {
            RowMarks id = new(s_schema, ["id"], static v => v[0] == "95"), key = new(dataset.Schema, ["key"], static _ => false);
            Assert.Equal(["95", "95"], Ids(id, threads));
            Assert.Equal(2 * Count, Ids(key, threads).Count);
            Assert.Equal(0, key.Asked);
        }

        List<string?> Ids(IRowTest test, int threads)
        {
            using IpcDatasetReader reader = dataset.OpenReader(new IpcReadOptions { FilterRows = true, RowTests = [test], MaxDegreeOfParallelism = threads });
            return [.. RowMarks.Rows(reader.ReadBatches()).Select(static r => r[0])];
        }
    }
}
