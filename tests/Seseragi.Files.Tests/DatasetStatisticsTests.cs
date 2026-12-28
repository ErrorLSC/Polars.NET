using System.IO.Compression;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;
using Microsoft.FSharp.Core;

namespace Seseragi.Files.Tests;

/// <summary>
/// What the files of ORC, Arrow IPC, Avro, CSV and JSON datasets say of them before they are read: how many rows, about or to the row, and of ORC the bounds of columns;
/// samples; and reads that pass over the first rows by the files' own counts, beside the same reads that are cut behind all rows.
/// </summary>
public sealed class DatasetStatisticsTests
{
    private static readonly Schema s_schema = new([new("x", Int32Type.Default, true), new("v", DoubleType.Default, true), new("day", Date32Type.Default, true), new("s", StringType.Default, true)], null);

    private readonly MemoryFileStore _store = new();

    /// <summary>The rows of the files, one of them without any.</summary>
    private static readonly int[] s_files = [3000, 0, 2500, 700];

    private static RecordBatch Rows(int first, int count)
    {
        int[] rows = [.. Enumerable.Range(first, count)];
        var x = new Int32Array.Builder().AppendRange(rows).Build();
        var v = new DoubleArray.Builder();
        var day = new Date32Array.Builder();
        var s = new StringArray.Builder();
        foreach (int i in rows)
        {
            v.Append(i % 5 == 0 ? (double?)null : i % 50 * 0.5);
            day.Append(new DateTime(2024, 1, 1).AddDays(i % 90));
            s.Append($"r{i % 7}");
        }
        return new(s_schema, [x, v.Build(), day.Build(), s.Build()], count);
    }

    private void Put(string format, string path, int first, int count)
    {
        using var stream = new MemoryStream();
        // Batches, stripes and blocks of a few hundred rows.
        RecordBatch[] batches = [.. Enumerable.Range(0, (count + 499) / 500).Select(b => Rows(first + b * 500, Math.Min(500, count - b * 500)))];
        switch (format)
        {
            case "orc":
                using (OrcWriter orc = OrcWriter.Create(stream, s_schema, new() { StripeBytes = 4096, RowIndexStride = 100, LeaveOpen = true }))
                {
                    foreach (RecordBatch batch in batches) orc.Write(batch);
                    orc.Complete();
                }
                break;
            case "avro":
                using (AvroWriter avro = AvroWriter.Create(stream, s_schema, new() { BlockSize = 4096, LeaveOpen = true }))
                {
                    foreach (RecordBatch batch in batches) avro.Write(batch);
                    avro.Complete();
                }
                break;
            default:
                using (IpcWriter ipc = IpcWriter.Create(stream, s_schema, new() { Format = format == "ipc" ? IpcFormat.File : IpcFormat.Stream, LeaveOpen = true }))
                {
                    foreach (RecordBatch batch in batches) ipc.Write(batch);
                    ipc.Complete();
                }
                break;
        }
        _store.Add(path, stream.ToArray());
    }

    private void PutAll(string format)
    {
        int first = 0;
        foreach (var (f, count) in s_files.Index())
        {
            Put(format, $"d/{f}.{format}", first, count);
            first += count;
        }
    }

    /// <summary>What the files of a dataset say, and its reader for a read: columns, rows passed over, the most given, threads.</summary>
    private static (DatasetStatistics Told, Func<string[], long, long?, int, IDatasetBatchReader> Read) Open(string format, IFileStore store)
    {
        switch (format)
        {
            case "orc":
                OrcDataset orc = OrcDataset.Open("d/*", new OrcDatasetOptions { Store = store, FileRowIndexColumn = "pos" });
                return (new OrcDatasetStatistics(orc), (columns, skip, most, threads) => orc.OpenReader(new() { Columns = columns, SkipRows = skip, MaxRows = most, MaxDegreeOfParallelism = threads }));
            case "avro":
                AvroDataset avro = AvroDataset.Open("d/*", new AvroDatasetOptions { Store = store, FileRowIndexColumn = "pos" });
                return (new AvroDatasetStatistics(avro), (columns, skip, most, threads) => avro.OpenReader(new() { Columns = columns, SkipRows = skip, MaxRows = most, MaxDegreeOfParallelism = threads, UnitBytes = 8192 }));
            default:
                IpcDataset ipc = IpcDataset.Open("d/*", new IpcDatasetOptions { Store = store, FileRowIndexColumn = "pos" });
                return (new IpcDatasetStatistics(ipc), (columns, skip, most, threads) => ipc.OpenReader(new() { Columns = columns, SkipRows = skip, MaxRows = most, MaxDegreeOfParallelism = threads }));
        }
    }

    private static List<string> Lines(IDatasetBatchReader reader)
    {
        using (reader) return ArrowRender.Rows(reader.ReadBatches());
    }

    public static TheoryData<string, int> Read => new() { { "orc", 1 }, { "orc", 4 }, { "avro", 1 }, { "avro", 4 }, { "ipc", 1 }, { "ipc", 4 }, { "ipcs", 1 }, { "ipcs", 4 } };

    [Theory]
    [MemberData(nameof(Read))]
    public async Task RowsPassedOver_AreTheFirstOnes_WhereverTheyEnd(string format, int threads)
    {
        PutAll(format);
        var (told, read) = Open(format, _store);
        Assert.True(told.Skips);
        List<string> all = Lines(read(["x", "s"], 0, null, threads));
        Assert.Equal(6200, all.Count);
        Assert.Equal("3000 | \"r4\" | 0", all[3000]); // each file's rows are numbered from its first
        foreach (long skip in (long[])[0, 1, 499, 500, 1234, 2999, 3000, 3001, 5499, 5500, 6199, 6200, 9999])
        {
            foreach (long? most in (long?[])[null, 1, 700, 4000])
            {
                List<string> expected = [.. all.Skip((int)skip).Take((int)(most ?? 10_000))];
                Assert.Equal(expected, Lines(read(["x", "s"], skip, most, threads)));
            }
        }
        List<string> behind = [];
        await foreach (RecordBatch batch in read(["x", "s"], 3100, 50, threads).ReadBatchesAsync()) behind.AddRange(ArrowRender.Rows([batch]));
        Assert.Equal(all[3100..3150], behind);
        Assert.Throws<ArgumentOutOfRangeException>(() => read(["x"], -1, null, threads));
    }

    [Theory]
    [MemberData(nameof(Read))]
    public void Rows_AreCounted_ToTheRow(string format, int threads)
    {
        PutAll(format);
        var (told, read) = Open(format, _store);
        Assert.Equal(6200, told.ExactRows);
        Assert.Equal(6200, told.EstimatedRows);
        // Read without a column the batches have their lengths alone, whatever is passed over.
        foreach (long skip in (long[])[0, 3100])
        {
            using IDatasetBatchReader reader = read([], skip, null, threads);
            long rows = 0;
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch) rows += batch.Length;
            }
            Assert.Equal(6200 - skip, rows);
        }
    }

    [Fact]
    public void AvroRows_OfWhichNothingIsRead_AreCountedByTheirBlocks()
    {
        PutAll("avro");
        AvroDataset dataset = AvroDataset.Open("d/*", new AvroDatasetOptions { Store = _store, FilePathColumn = "file" });
        using AvroDatasetReader reader = dataset.OpenReader(new() { Columns = ["file"], UnitBytes = 8192 });
        Assert.Equal(s_files.Index().Where(static f => f.Item > 0).Select(static f => ($"\"d/{f.Index}.avro\"", f.Item)), ArrowRender.Rows(reader.ReadBatches()).CountBy(static r => r).Select(static r => (r.Key, r.Value)));
        // A block that does not end as the header says fails the read of it so too.
        Put("avro", "e/0.avro", 0, 3000);
        byte[] damaged = Bytes("e/0.avro");
        damaged[^1] ^= 1;
        _store.Add("f/0.avro", damaged);
        using AvroDatasetReader failing = AvroDataset.Open("f/*", new AvroDatasetOptions { Store = _store }).OpenReader(new() { Columns = [] });
        Assert.Contains("f/0.avro: Avro sync marker mismatch", Assert.Throws<AvroFormatException>(() => ArrowRender.Rows(failing.ReadBatches())).Message);
        _store.Add("g/0.avro", damaged[..^20]);
        using AvroDatasetReader cut = AvroDataset.Open("g/*", new AvroDatasetOptions { Store = _store }).OpenReader(new() { Columns = [] });
        Assert.Contains("ends within a block", Assert.Throws<AvroFormatException>(() => ArrowRender.Rows(cut.ReadBatches())).Message);
        // Asked beforehand it says nothing: the read tells what is wrong.
        Assert.Null(new AvroDatasetStatistics(AvroDataset.Open("g/*", new AvroDatasetOptions { Store = _store })).ExactRows);
    }

    private byte[] Bytes(string path)
    {
        var source = (IRandomAccess)_store.OpenAsync(path).AsTask().GetAwaiter().GetResult()!;
        byte[] bytes = new byte[source.Length];
        source.ReadAt(0, bytes);
        return bytes;
    }

    [Theory]
    [InlineData("orc")]
    [InlineData("avro")]
    [InlineData("ipc")]
    public void RowsAreNotPassedOver_WhereReadingThemWouldTellWhichTheyAre(string format)
    {
        PutAll(format);
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Gt, ScalarExpr.NewColumn("x"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(3)));
        foreach (var (by, index) in ((ScalarExpr?, string?)[])[(filter, null), (null, "i")])
        {
            Assert.Throws<ArgumentException>(() => (IDisposable)(format switch
            {
                "orc" => OrcDataset.Open("d/*", new OrcDatasetOptions { Store = _store }).OpenReader(new() { SkipRows = 1, Filter = by, RowIndexColumn = index }),
                "avro" => AvroDataset.Open("d/*", new AvroDatasetOptions { Store = _store }).OpenReader(new() { SkipRows = 1, Filter = by, RowIndexColumn = index }),
                _ => IpcDataset.Open("d/*", new IpcDatasetOptions { Store = _store }).OpenReader(new() { SkipRows = 1, Filter = by, RowIndexColumn = index }),
            }));
        }
    }

    [Fact]
    public void OrcFooters_SayTheBoundsOfNumbersAndDates()
    {
        PutAll("orc");
        DatasetStatistics told = Open("orc", _store).Told;
        Assert.Equal((LiteralValue.NewInt64(0), LiteralValue.NewInt64(6199)), told.RangeOf("x"));
        Assert.Equal((LiteralValue.NewFloat64(0.5), LiteralValue.NewFloat64(24.5)), told.RangeOf("v"));
        int first = new DateOnly(2024, 1, 1).DayNumber - new DateOnly(1970, 1, 1).DayNumber;
        Assert.Equal((LiteralValue.NewInt64(first), LiteralValue.NewInt64(first + 89)), told.RangeOf("day"));
        Assert.Null(told.RangeOf("s"));
        Assert.Null(told.RangeOf("pos"));
        Assert.Null(told.RangeOf("none"));
        Assert.Equal(0.2, told.OfColumn("v")!.Value.NullFraction.Value, 3);
        Assert.Equal(7, told.OfColumn("s")!.Value.DistinctCount.Value);
    }

    [Fact]
    public void AFileWithoutAColumn_HasNullsAlone_AndAPartitionIsNotTheFiles()
    {
        Put("orc", "p/k=1/0.orc", 0, 1000);
        using var stream = new MemoryStream();
        var other = new Schema([new("x", Int32Type.Default, true)], null);
        using (OrcWriter orc = OrcWriter.Create(stream, other, new() { LeaveOpen = true }))
        {
            orc.Write(new(other, [new Int32Array.Builder().AppendRange(Enumerable.Range(5000, 1000)).Build()], 1000));
            orc.Complete();
        }
        _store.Add("p/k=2/0.orc", stream.ToArray());
        var told = new OrcDatasetStatistics(OrcDataset.Open("p", new OrcDatasetOptions { Store = _store, AllowMissingColumns = true }));
        Assert.Equal((LiteralValue.NewInt64(0), LiteralValue.NewInt64(5999)), told.RangeOf("x"));
        Assert.Equal(0.5, told.OfColumn("day")!.Value.NullFraction.Value, 3);
        Assert.Null(told.OfColumn("k"));
    }

    [Fact]
    public void OfAPartitionColumn_ParquetFootersSayNothing()
    {
        foreach (int k in (int[])[1, 2])
        {
            using var stream = new MemoryStream();
            using (ParquetWriter parquet = ParquetWriter.Create(stream, s_schema))
            {
                parquet.Write(Rows(k * 1000, 1000));
                parquet.Complete();
            }
            _store.Add($"q/k={k}/0.parquet", stream.ToArray());
        }
        var told = new ParquetDatasetStatistics(ParquetDataset.Open("q", new ParquetDatasetOptions { Store = _store }));
        Assert.Equal(0, told.TryGetColumnStatistics("x")!.Value.NullFraction.Value);
        Assert.Null(told.TryGetColumnStatistics("k")); // not that all of its values are null
        Assert.Null(told.TryGetColumnRange("k"));
    }

    /// <summary>Many files: some of them are looked at, and the rest taken by their sizes.</summary>
    [Theory]
    [InlineData("orc")]
    [InlineData("avro")]
    [InlineData("ipc")]
    public void OfManyFiles_SomeAreLookedAt(string format)
    {
        for (int f = 0; f < 70; f++) Put(format, $"d/{f:D3}.{format}", f * 20, 20);
        DatasetStatistics told = Open(format, _store).Told;
        Assert.InRange(told.EstimatedRows!.Value, 1300, 1500);
        Assert.Null(told.ExactRows);
        Assert.Null(told.RangeOf("x")); // those not looked at may go beyond
    }

    private void Text(string path, string text) => _store.Add(path, Encoding.UTF8.GetBytes(text));

    private long? Estimated(CountRecords count, params (string Path, long Size)[] files) =>
        new TextDatasetStatistics(_store, [.. files.Select(static f => new OrcDatasetFile(f.Path, f.Size))], new FileVersions(files.Length), count).EstimatedRows;

    [Fact]
    public void RecordsOfText_AreEstimatedByTheFirstOnesAndTheSizes()
    {
        string small = string.Concat(Enumerable.Range(0, 100).Select(static i => $"{i},\"a\nb\"\n")), large = string.Concat(Enumerable.Range(0, 50_000).Select(static i => $"{i % 90 + 10},abc\n"));
        Text("small", small);
        Text("large", large);
        CountRecords lines = static (text, whole) => TextDatasetStatistics.Lines(text, (byte)'"', whole);
        Assert.Equal(100, Estimated(lines, ("small", small.Length)));
        Assert.InRange(Estimated(lines, ("large", large.Length))!.Value, 49_900, 50_100);
        using var packed = new MemoryStream();
        using (var gzip = new GZipStream(packed, CompressionLevel.Fastest, leaveOpen: true)) gzip.Write(Encoding.UTF8.GetBytes(large));
        _store.Add("packed", packed.ToArray());
        Assert.InRange(Estimated(lines, ("packed", packed.Length))!.Value, 45_000, 55_000);
        // Of more files than are looked at the others count by their sizes.
        for (int f = 0; f < 9; f++) Text($"f{f}", small);
        Assert.Equal(900, Estimated(lines, [.. Enumerable.Range(0, 9).Select(f => ($"f{f}", (long)small.Length))]));
        Assert.Null(Estimated(lines, ("none", 10)));
    }

    [Theory]
    [InlineData("a\nb\nc", 3, 2)]
    [InlineData("a\nb\n", 2, 2)]
    [InlineData("a\rb\rc\r", 3, 3)]
    [InlineData("\"a\nb\"\n\"c\"\"\n\"\nd", 3, 2)]
    [InlineData("", 0, 0)]
    public void Lines_EndOutsideQuotes(string text, long whole, long part)
    {
        Assert.Equal(whole, TextDatasetStatistics.Lines(Encoding.UTF8.GetBytes(text), (byte)'"', true));
        Assert.Equal(part, TextDatasetStatistics.Lines(Encoding.UTF8.GetBytes(text), (byte)'"', false));
    }

    [Theory]
    [InlineData("""[{"a": {"b": 1}}, {"a": [{}, {}]}, {"a": "}]\"}{"}, {"a": """, 3)]
    [InlineData("""  {"a": {"b": 1}}""", 1)]
    [InlineData("[]", 0)]
    [InlineData("""[{"a": "\\"}, {"a": 1}]""", 2)]
    public void Elements_AreTheObjectsOfADocumentsArray(string text, long elements) => Assert.Equal(elements, TextDatasetStatistics.Elements(Encoding.UTF8.GetBytes(text)));
}
