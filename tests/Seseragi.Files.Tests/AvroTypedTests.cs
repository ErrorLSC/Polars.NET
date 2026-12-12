using Apache.Arrow;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Seseragi.Files.Tests.Parquet;

namespace Seseragi.Files.Tests;

/// <summary>
/// <see cref="AvroWriter{T}"/> and <see cref="AvroReader{T}"/>: rows written as <see cref="Kaminari.Sazanami.Data.Building.ArrowRowBuilder{T}"/>
/// lays them out come back with every codec, from a path, a stream and memory; however the rows are passed; a predicate is
/// evaluated by the reader; a given writer schema and a reader schema apply; failures give the file up.
/// </summary>
public sealed class AvroTypedTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("seseragi-avro-typed").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private string Path(string name) => System.IO.Path.Combine(_dir, name);

    public static TheoryData<string> Codecs => ["null", "deflate", "snappy", "zstandard"];

    private static IAvroCompression Compression(string name) => name switch
    {
        "deflate" => new DeflateCompression(),
        "snappy" => SnappyCompression.Instance,
        "zstandard" => new ZstandardCompression(),
        _ => NoCompression.Instance,
    };

    private static void Same(Trade[] expected, List<Trade> read) => ParquetWriterOfTTests.AllSame(expected, read);

    [Theory]
    [MemberData(nameof(Codecs))]
    public async Task Rows_ComeBack_FromAPath_AStream_AndMemory(string codec)
    {
        Trade[] rows = ParquetWriterOfTTests.Trades(40_000);
        string path = Path("trades.avro");
        AvroWriter.WriteRows(path, rows, new AvroWriteOptions { Compression = Compression(codec) });
        using (AvroReader raw = AvroReader.Open(path)) Assert.Equal(codec, raw.Codec);
        foreach (int parallelism in (int[])[1, 8, -1])
        {
            var options = new AvroReadOptions { MaxDegreeOfParallelism = parallelism };
            Same(rows, AvroReader.ReadList<Trade>(path, options: options));
            Same(rows, await AvroReader.ReadListAsync<Trade>(path, options: options));
            using (var stream = File.OpenRead(path)) Same(rows, AvroReader.ReadList<Trade>(stream, options: options));
            using (AvroReader<Trade> fromMemory = AvroReader<Trade>.Open(await File.ReadAllBytesAsync(path), options: options)) Same(rows, fromMemory.ReadList());
            await using AvroReader<Trade> async = await AvroReader<Trade>.OpenAsync(path, options: options);
            List<Trade> streamed = [];
            await foreach (Trade trade in async.ReadRowsAsync()) streamed.Add(trade);
            Same(rows, streamed);
        }
    }

    /// <summary>The rows come back the same however they were passed: an array, a list, a lazy sequence, async, row by row.</summary>
    [Fact]
    public async Task HoweverTheRowsArePassed_TheyComeBackTheSame()
    {
        Trade[] rows = ParquetWriterOfTTests.Trades(20_050);
        var written = new Dictionary<string, string>();
        foreach (string way in (string[])["array", "list", "lazy", "async", "by-row", "mixed"])
        {
            string path = written[way] = Path($"{way}.avro");
            await using var writer = AvroWriter<Trade>.Create(path);
            switch (way)
            {
                case "array": writer.WriteRows(rows); break;
                case "list": writer.WriteRows(rows.ToList()); break;
                case "lazy": writer.WriteRows(rows.Select(r => r)); break;
                case "async": await writer.WriteRowsAsync(rows.ToAsyncEnumerable()); break;
                case "by-row": foreach (Trade row in rows) writer.WriteRow(row); break;
                default:
                    writer.WriteRows(rows[..10]);
                    writer.WriteRow(rows[10]);
                    writer.Flush();
                    await writer.WriteRowsAsync(rows[11..20_010]);
                    await writer.WriteRowsAsync(rows.Skip(20_010).ToAsyncEnumerable());
                    break;
            }
            Assert.Equal(rows.Length, writer.RowCount);
        }
        foreach (string path in written.Values) Same(rows, AvroReader.ReadList<Trade>(path));
    }

    [Fact]
    public void APredicate_IsEvaluatedByTheReader()
    {
        Trade[] rows = ParquetWriterOfTTests.Trades(30_000);
        string path = Path("trades.avro");
        AvroWriter.WriteRows(path, rows);
        foreach (int parallelism in (int[])[1, 8])
        {
            var options = new AvroReadOptions { MaxDegreeOfParallelism = parallelism };
            using (AvroReader<Trade> reader = AvroReader<Trade>.Open(path, t => (t.Id < 10 || t.Id >= 29_000) && t.Note != null, options))
                Assert.Equal(rows.Where(t => (t.Id < 10 || t.Id >= 29_000) && t.Note != null).Select(t => t.Id), reader.ReadRows().Select(t => t.Id));
            using (AvroReader<Trade> reader = AvroReader<Trade>.Open(path, t => t.Symbol == "SYM5" && t.Fee > 100, options))
            {
                Assert.True(reader.FiltersExactly);
                Assert.True(reader.Inner.FiltersExactly); // evaluated by the reader as it decodes
                Assert.Equal(rows.Where(t => t.Symbol == "SYM5" && t.Fee > 100).Select(t => t.Id), reader.ReadRows().Select(t => t.Id));
            }
            // A row limit counts the rows delivered.
            using (AvroReader<Trade> reader = AvroReader<Trade>.Open(path, t => t.Flag, options with { MaxRows = 12_000 }))
                Assert.Equal(rows.Where(t => t.Flag).Take(12_000).Select(t => t.Id), reader.ReadRows().Select(t => t.Id));
        }
        // Only the members' columns are decoded.
        using AvroReader<Narrow> narrow = AvroReader<Narrow>.Open(path);
        Assert.Equal(["Id", "Symbol"], narrow.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal(rows.Select(t => new Narrow(t.Id, t.Symbol)), narrow.ReadList());
    }

    /// <summary>Maps keyed by strings (Avro maps) and by other types (arrays of key/value records), nested in lists and records.</summary>
    [Fact]
    public void Maps_RoundTrip()
    {
        Priced[] priced =
        [
            new(1, new Dictionary<string, decimal> { ["a"] = 1.5m, ["b"] = 2m }, new Venues(new() { [7] = "x", [8] = null }), [new() { ["p"] = 1 }]),
            new(2, null, null, null),
            new(3, new Dictionary<string, decimal>(), new Venues([]), [[]]),
        ];
        string path = Path("priced.avro");
        AvroWriter.WriteRows(path, priced);
        List<Priced> read = AvroReader.ReadList<Priced>(path);
        Assert.Equal(3, read.Count);
        Assert.Equal(priced[0].Prices, read[0].Prices);
        Assert.Equal(priced[0].Venues!.Codes, read[0].Venues!.Codes);
        Assert.Equal(priced[0].Tiers![0], read[0].Tiers![0]);
        Assert.Null(read[1].Prices);
        Assert.Null(read[1].Venues);
        Assert.Empty(read[2].Prices!);
        Assert.Empty(read[2].Venues!.Codes);
        Assert.Empty(read[2].Tiers![0]);
    }

    /// <summary>ColumnIndices names the columns by position; members whose columns the options leave out are not read.</summary>
    [Fact]
    public void TheOptionsColumns_NarrowWhatIsRead()
    {
        string path = Path("narrow.avro");
        AvroWriter.WriteRows(path, [new Narrow(1, "a"), new Narrow(2, "b")]);
        using (AvroReader<Narrow> byIndex = AvroReader<Narrow>.Open(path, options: new AvroReadOptions { ColumnIndices = [1, 0] }))
        {
            Assert.Equal(["Id", "Symbol"], byIndex.Schema.FieldsList.Select(f => f.Name)); // in the file's order
            Assert.Equal([new Narrow(1, "a"), new Narrow(2, "b")], byIndex.ReadList());
        }
        Assert.Contains("Column index 2 is out of range (2 columns)",
            Assert.Throws<ArgumentOutOfRangeException>(() => AvroReader<Narrow>.Open(path, options: new AvroReadOptions { ColumnIndices = [2] })).Message);
        using AvroReader<Narrow> idOnly = AvroReader<Narrow>.Open(path, options: new AvroReadOptions { Columns = ["Id"] });
        Assert.Equal(["Id"], idOnly.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal([new Narrow(1, null!), new Narrow(2, null!)], idOnly.ReadList());
    }

    [Fact]
    public void Rows_AreReadOnce_AndAMemberWithoutAColumn_IsNamed()
    {
        string path = Path("narrow.avro");
        AvroWriter.WriteRows(path, [new Narrow(1, "a"), new Narrow(2, "b")]);
        using AvroReader<Narrow> reader = AvroReader<Narrow>.Open(path);
        Assert.Equal(2, reader.ReadRows().Count());
        Assert.Contains("read once", Assert.Throws<InvalidOperationException>(() => reader.ReadList()).Message);
        Assert.Contains("no column for the member 'Nowhere'", Assert.Throws<ArgumentException>(() => AvroReader<Missing>.Open(path)).Message);
    }

    /// <summary>A given writer schema names the records and fields; a field the rows lack writes its default, and a reader schema adds one.</summary>
    [Fact]
    public void AWriterSchema_AndAReaderSchema_Apply()
    {
        var writerSchema = AvroSchema.Parse("""
            {"type": "record", "name": "Narrow", "namespace": "com.example", "fields": [
              {"name": "Id", "type": "long"},
              {"name": "Symbol", "type": "string"},
              {"name": "Venue", "type": "string", "default": "XNAS"}]}
            """);
        string path = Path("given.avro");
        using (var writer = AvroWriter<Narrow>.Create(path, new AvroWriteOptions { WriterSchema = writerSchema }))
        {
            Assert.Equal("com.example.Narrow", ((AvroRecordSchema)writer.WriterSchema).FullName);
            writer.WriteRows([new Narrow(1, "a"), new Narrow(2, "b")]);
        }
        Assert.Equal([new Narrow(1, "a"), new Narrow(2, "b")], AvroReader.ReadList<Narrow>(path));
        Assert.Equal([new Venued(1, "XNAS"), new Venued(2, "XNAS")], AvroReader.ReadList<Venued>(path));

        // A reader schema adds a field the file lacks, with its default.
        string plain = Path("plain.avro");
        AvroWriter.WriteRows(plain, [new Narrow(7, "z")]);
        var readerSchema = AvroSchema.Parse("""
            {"type": "record", "name": "Narrow", "fields": [
              {"name": "Id", "type": "long"},
              {"name": "Venue", "type": "string", "default": "XLON"}]}
            """);
        Assert.Equal([new Venued(7, "XLON")], AvroReader.ReadList<Venued>(plain, options: new AvroReadOptions { ReaderSchema = readerSchema }));
    }

    [Fact]
    public async Task AFailedWrite_DeletesThePartialFile_OrLeavesAStreamWithoutItsLastBlock()
    {
        string path = Path("failed.avro");
        Leg?[] rows = [new Leg(1, "a"), null];
        Assert.Throws<ArgumentException>(() => AvroWriter.WriteRows(path, rows));
        Assert.False(File.Exists(path));
        await Assert.ThrowsAsync<ArgumentException>(() => AvroWriter.WriteRowsAsync(path, rows.ToAsyncEnumerable()));
        Assert.False(File.Exists(path));

        // Into a stream: the rows of the failed batch are not written, the file not completed (it reads short of none of
        // the rows before: here, none at all).
        using var stream = new MemoryStream();
        Assert.Throws<ArgumentException>(() => AvroWriter.WriteRows(stream, rows, new AvroWriteOptions { LeaveOpen = true }));
        Assert.Equal(0, stream.Length);
    }

    /// <summary>A writer disposed without Complete completes the file (as AvroWriter does).</summary>
    [Fact]
    public void Dispose_CompletesTheFile()
    {
        string path = Path("disposed.avro");
        using (var writer = AvroWriter<Narrow>.Create(path)) writer.WriteRow(new Narrow(3, "c"));
        Assert.Equal([new Narrow(3, "c")], AvroReader.ReadList<Narrow>(path));
    }

    public sealed record Narrow(long Id, string Symbol);

    public sealed record Venued(long Id, string Venue);

    public sealed record Missing(long Id, string Nowhere);

    [Fact]
    public void A_typed_dataset_reader_takes_column_indices()
    {
        string dir = Path("indexed");
        AvroDatasetWriter.WriteRows(dir, [new Narrow(1, "a"), new Narrow(2, "b")]);
        // Positions in the dataset's schema: the members it leaves out stay at their defaults.
        Assert.Equal([new Narrow(1, null!), new Narrow(2, null!)], AvroDataset.ReadList<Narrow>(dir, readOptions: new AvroReadOptions { ColumnIndices = [0] }));
        Assert.Equal([new Narrow(0, "a"), new Narrow(0, "b")], AvroDataset.ReadList<Narrow>(dir, readOptions: new AvroReadOptions { ColumnIndices = [1] }));
        Assert.Contains("Column index 2 is out of range (2 columns)",
            Assert.Throws<ArgumentOutOfRangeException>(() => AvroDataset.ReadList<Narrow>(dir, readOptions: new AvroReadOptions { ColumnIndices = [2] })).Message);
    }
}
