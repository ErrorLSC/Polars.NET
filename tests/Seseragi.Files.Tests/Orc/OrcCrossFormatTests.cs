using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// One table in four formats read as datasets alike: pyarrow's ORC fixtures, and the tables pyarrow wrote them from
/// written by this library as Parquet, Arrow IPC and Avro. Read with the schema Iceberg reads them in (the source's,
/// strings and binaries as views), every format gives the same batches' schema, the same rows (selected by number,
/// numbered across files and within each, filtered), and says alike whether it filtered them exactly.
/// </summary>
public sealed class OrcCrossFormatTests : IDisposable
{
    private static readonly string Data = Path.Combine(AppContext.BaseDirectory, "TestData", "orc", "datasets");

    private static readonly string[] Names = ["wide_a", "wide_b", "wide_c"];

    private readonly string _root = Directory.CreateTempSubdirectory("seseragi-orc-cross-").FullName;

    private readonly Schema _schema;

    public OrcCrossFormatTests()
    {
        using (IpcFile first = IpcFile.Open(Path.Combine(Data, Names[0] + ".arrow"))) _schema = ParquetDataset.Layout(first.Schema, views: true);
        foreach (string name in Names)
        {
            using IpcFile source = IpcFile.Open(Path.Combine(Data, name + ".arrow"));
            using IpcReader reader = source.OpenReader();
            List<RecordBatch> batches = [.. reader.ReadBatches()];
            try
            {
                using (ParquetWriter writer = ParquetWriter.Create(At(name, "parquet"), source.Schema, new ParquetWriteOptions { RowGroupRows = 64 }))
                {
                    foreach (RecordBatch batch in batches) writer.Write(batch);
                    writer.Complete();
                }
                using (IpcWriter writer = IpcWriter.Create(At(name, "arrow"), source.Schema))
                {
                    foreach (RecordBatch batch in batches) writer.Write(batch);
                    writer.Complete();
                }
                using (AvroWriter writer = AvroWriter.Create(At(name, "avro"), source.Schema, new AvroWriteOptions { BlockSize = 1024 }))
                {
                    foreach (RecordBatch batch in batches) writer.Write(batch);
                    writer.Complete();
                }
            }
            finally
            {
                foreach (RecordBatch batch in batches) batch.Dispose();
            }
        }
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private string At(string name, string extension) => Path.Combine(_root, $"{name}.{extension}");

    /// <summary>What a dataset read gives: the batches' column types, their rows, whether filtered exactly.</summary>
    private sealed record Read(string[] Types, List<string> Rows, bool Exactly);

    /// <summary>How each format's dataset is read: the rows of each file selected (null: all), the columns, the filter, the numbering.</summary>
    private sealed record Case(RowRanges?[]? Rows = null, string[]? Columns = null, ScalarExpr? Filter = null, bool Numbered = false, int Threads = 1);

    private static Read Of(Schema schema, IEnumerable<RecordBatch> batches, bool exactly)
    {
        List<string> rows = [];
        foreach (RecordBatch batch in batches)
        {
            using (batch) rows.AddRange(ArrowRender.Rows(batch));
        }
        return new Read([.. schema.FieldsList.Select(f => $"{f.Name}: {ArrowTypes.Describe(f.DataType)}")], rows, exactly);
    }

    private Read Orc(Case c)
    {
        using OrcDataset dataset = OrcDataset.Open([.. Names.Select((n, i) => new OrcDatasetFile(Path.Combine(Data, n + ".orc"), Rows: c.Rows?[i]))],
            new OrcDatasetOptions { Schema = _schema, FileRowIndexColumn = c.Numbered ? "_pos" : null });
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions
        {
            Columns = c.Columns, Filter = c.Filter, FilterRows = c.Filter is not null, RowIndexColumn = c.Numbered ? "_row" : null, MaxDegreeOfParallelism = c.Threads,
        });
        return Of(reader.Schema, reader.ReadBatches(), reader.FiltersExactly);
    }

    private Read Parquet(Case c)
    {
        using ParquetDataset dataset = ParquetDataset.Open([.. Names.Select((n, i) => new ParquetDatasetFile(At(n, "parquet"), Rows: c.Rows?[i]))],
            new ParquetDatasetOptions { Schema = _schema, FileRowIndexColumn = c.Numbered ? "_pos" : null });
        using ParquetDatasetReader reader = dataset.OpenReader(new ParquetReadOptions
        {
            Columns = c.Columns, Filter = c.Filter, FilterRows = c.Filter is not null, RowIndexColumn = c.Numbered ? "_row" : null, MaxDegreeOfParallelism = c.Threads,
        });
        return Of(reader.Schema, reader.ReadBatches(), reader.FiltersExactly);
    }

    private Read Avro(Case c)
    {
        using AvroDataset dataset = AvroDataset.Open([.. Names.Select((n, i) => new AvroDatasetFile(At(n, "avro"), Rows: c.Rows?[i]))],
            new AvroDatasetOptions { Schema = _schema, FileRowIndexColumn = c.Numbered ? "_pos" : null });
        using AvroDatasetReader reader = dataset.OpenReader(new AvroReadOptions
        {
            Columns = c.Columns, Filter = c.Filter, FilterRows = c.Filter is not null, RowIndexColumn = c.Numbered ? "_row" : null, MaxDegreeOfParallelism = c.Threads,
        });
        return Of(reader.Schema, reader.ReadBatches(), reader.FiltersExactly);
    }

    /// <summary>Arrow IPC datasets select no rows by number: compared on the cases without.</summary>
    private Read Ipc(Case c)
    {
        using IpcDataset dataset = IpcDataset.Open([.. Names.Select(n => new IpcDatasetFile(At(n, "arrow")))],
            new IpcDatasetOptions { Schema = _schema, FileRowIndexColumn = c.Numbered ? "_pos" : null });
        using IpcDatasetReader reader = dataset.OpenReader(new IpcReadOptions
        {
            Columns = c.Columns, Filter = c.Filter, FilterRows = c.Filter is not null, RowIndexColumn = c.Numbered ? "_row" : null,
        });
        return Of(reader.Schema, reader.ReadBatches(), reader.FiltersExactly);
    }

    private void Alike(Case c)
    {
        Read orc = Orc(c);
        Assert.NotEmpty(orc.Rows);
        List<(string Format, Read Read)> others = [("parquet", Parquet(c)), ("avro", Avro(c))];
        if (c.Rows is null) others.Add(("ipc", Ipc(c)));
        foreach (var (format, read) in others)
        {
            Assert.True(orc.Types.SequenceEqual(read.Types), $"{format}: [{string.Join(", ", read.Types)}] vs ORC's [{string.Join(", ", orc.Types)}]");
            Assert.True(orc.Exactly == read.Exactly, $"{format} filters exactly: {read.Exactly}, ORC: {orc.Exactly}");
            Assert.Equal(read.Rows.Count, orc.Rows.Count);
            for (int r = 0; r < orc.Rows.Count; r++) Assert.True(read.Rows[r] == orc.Rows[r], $"{format} row {r}:\n{read.Rows[r]}\nORC:\n{orc.Rows[r]}");
        }
    }

    private static ScalarExpr Column(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Int(long value) => ScalarExpr.NewLiteral(LiteralValue.NewInt64(value));

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void Every_row_numbered_across_files_and_within_each(int threads) => Alike(new Case(Numbered: true, Threads: threads));

    [Fact]
    public void Columns_selected() => Alike(new Case(Columns: ["tstz", "m", "id", "st"]));

    [Fact]
    public void Rows_selected_by_number() =>
        Alike(new Case(Rows: [RowRanges.Of([(5, 90), (250, 1), (499, 1)]), RowRanges.Of([(40, 20)]), RowRanges.Empty], Numbered: true, Threads: 3));

    public static TheoryData<string> Filters() => ["i < 0", "d > 0 or id >= 790", "s = 's13x'", "id >= 3 and id < 700 and b"];

    private static ScalarExpr FilterOf(string name) => name switch
    {
        "i < 0" => ScalarExpr.NewBinary(BinaryOp.Lt, Column("i"), Int(0)),
        "d > 0 or id >= 790" => ScalarExpr.NewBinary(BinaryOp.Or,
            ScalarExpr.NewBinary(BinaryOp.Gt, Column("d"), ScalarExpr.NewLiteral(LiteralValue.NewFloat64(0))),
            ScalarExpr.NewBinary(BinaryOp.GtEq, Column("id"), Int(790))),
        "s = 's13x'" => ScalarExpr.NewBinary(BinaryOp.Eq, Column("s"), ScalarExpr.NewLiteral(LiteralValue.NewString("s13x"))),
        "id >= 3 and id < 700 and b" => ScalarExpr.NewBinary(BinaryOp.And,
            ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.GtEq, Column("id"), Int(3)), ScalarExpr.NewBinary(BinaryOp.Lt, Column("id"), Int(700))),
            Column("b")),
        _ => throw new ArgumentOutOfRangeException(nameof(name)),
    };

    [Theory]
    [MemberData(nameof(Filters))]
    public void Rows_filtered(string filter) => Alike(new Case(Filter: FilterOf(filter), Numbered: true, Threads: 2));

    [Theory]
    [MemberData(nameof(Filters))]
    public void Rows_selected_and_filtered(string filter) =>
        Alike(new Case(Rows: [RowRanges.Of([(0, 300)]), RowRanges.Of([(10, 290)]), null], Columns: ["id", "s"], Filter: FilterOf(filter)));
}
