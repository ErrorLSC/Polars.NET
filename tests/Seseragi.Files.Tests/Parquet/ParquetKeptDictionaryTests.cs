using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>Columns of strings that stay the dictionaries they are in the file (<see cref="ParquetReadOptions.KeepDictionaries"/>): the same values, in fewer strings.</summary>
public sealed class ParquetKeptDictionaryTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("kept-dictionaries").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    // The column `Few` has 40 values and nulls, `All` a value of its own for each row, `Mixed` few values first and then too many for its dictionary page: of its three chunks the first alone is a dictionary throughout.
    private string Write(string name, int rows, string few = "Few")
    {
        PooledArrowAllocator memory = PooledArrowAllocator.Instance;
        Int32Array.Builder ids = new();
        StringArray.Builder repeated = new(), all = new(), mixed = new();
        for (int i = 0; i < rows; i++)
        {
            ids.Append(i);
            _ = i % 13 == 5 ? repeated.AppendNull() : repeated.Append(i % 2 == 0 ? $"v{i % 40}" : $"a value too long for a view {i % 40}");
            all.Append($"a value of row {i} alone");
            mixed.Append(i < rows / 2 ? $"m{i % 3}" : $"a value of row {i} alone");
        }
        Schema schema = new([new Field("Id", Int32Type.Default, false), new Field(few, StringType.Default, true), new Field("All", StringType.Default, true), new Field("Mixed", StringType.Default, true)], null);
        string path = Path.Combine(_directory, name);
        using RecordBatch batch = new(schema, [ids.Build(memory), repeated.Build(memory), all.Build(memory), mixed.Build(memory)], rows);
        using ParquetWriter writer = ParquetWriter.Create(path, schema, new ParquetWriteOptions { RowGroupRows = 700, DataPageRows = 100, DictionaryPageBytes = 2000 });
        writer.Write(batch);
        return path;
    }

    private static readonly string[] Strings = ["Few", "All", "Mixed"];

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void TheValues_AreThoseOfTheColumnReadPlain(int threads)
    {
        using ParquetFile file = ParquetFile.Open(Write("a.parquet", 2000));
        ScalarExpr few = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("Id"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(1500)));
        ParquetReadOptions plain = new() { BatchSize = 300, MaxDegreeOfParallelism = threads };
        foreach (var (options, kept) in ((ParquetReadOptions, int)[])[(plain, 4), (plain with { Columns = ["Few", "Id"] }, 3), (plain with { Columns = ["All", "Mixed"] }, 1),
            (plain with { Filter = few, FilterRows = true }, -1), (plain with { MaxRows = 750 }, -1), (plain with { FromEnd = true }, 0)])
        {
            using ParquetReader without = file.OpenReader(options), with = file.OpenReader(options with { KeepDictionaries = Strings });
            List<RecordBatch> expected = [.. without.ReadBatches()], read = [.. with.ReadBatches()];
            Assert.Equal(expected.SelectMany(Values), read.SelectMany(Values));
            Assert.Equal(0, without.KeptDictionaries);
            if (kept >= 0) Assert.Equal(kept, with.KeptDictionaries);
            foreach (RecordBatch batch in read)
            {
                int at = batch.Schema.GetFieldIndex("Few");
                if (kept > 0 && at >= 0) Assert.Equal(40, Assert.IsType<DictionaryArray>(batch.Column(at)).Dictionary.Length);
                if (batch.Schema.GetFieldIndex("All") is >= 0 and var all) Assert.IsType<StringViewArray>(batch.Column(all));
            }
            foreach (RecordBatch batch in (RecordBatch[])[.. expected, .. read]) batch.Dispose();
        }
    }

    /// <summary>The same behind a filter, whichever way the rows it keeps are read, few or many of them; the filter's own column too.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void BehindAFilter_TheValuesAreThoseToo(int threads)
    {
        using ParquetFile file = ParquetFile.Open(Write("f.parquet", 2000));
        ScalarExpr id = ScalarExpr.NewColumn("Id"), few = ScalarExpr.NewColumn("Few");
        ScalarExpr[] filters =
        [
            ScalarExpr.NewBinary(BinaryOp.Lt, id, ScalarExpr.NewLiteral(LiteralValue.NewInt32(1900))),
            ScalarExpr.NewBinary(BinaryOp.Eq, id, ScalarExpr.NewLiteral(LiteralValue.NewInt32(1234))),
            ScalarExpr.NewBinary(BinaryOp.Eq, few, ScalarExpr.NewLiteral(LiteralValue.NewString("v8"))),
            ScalarExpr.NewBinary(BinaryOp.NotEq, few, ScalarExpr.NewLiteral(LiteralValue.NewString("v8"))),
        ];
        foreach (LateMaterialization mode in Enum.GetValues<LateMaterialization>())
        {
            foreach (ScalarExpr filter in filters)
            {
                ParquetReadOptions plain = new() { Filter = filter, FilterRows = true, LateMaterialization = mode, BatchSize = 300, MaxDegreeOfParallelism = threads };
                using ParquetReader without = file.OpenReader(plain), with = file.OpenReader(plain with { KeepDictionaries = Strings });
                List<RecordBatch> expected = [.. without.ReadBatches()], read = [.. with.ReadBatches()];
                Assert.NotEmpty(expected);
                Assert.Equal(expected.SelectMany(Values), read.SelectMany(Values));
                Assert.All(read, static b => Assert.IsType<DictionaryArray>(b.Column(1)));
                foreach (RecordBatch batch in (RecordBatch[])[.. expected, .. read]) batch.Dispose();
            }
        }
    }

    /// <summary>Of a dataset's files each keeps what it can, by the names the dataset gives the columns; a column that converts to the dataset's type comes in that.</summary>
    [Fact]
    public void ADatasetsFiles_KeepByTheDatasetsNames()
    {
        Directory.CreateDirectory(Path.Combine(_directory, "d"));
        Write("d/a.parquet", 900);
        Write("d/b.parquet", 900, few: "FEW");
        foreach (IArrowType text in (IArrowType[])[StringViewType.Default, StringType.Default, LargeStringType.Default])
        {
            Schema schema = new([new Field("Id", Int64Type.Default, true), new Field("Few", text, true), new Field("Mixed", StringViewType.Default, true)], null);
            ParquetDataset dataset = ParquetDataset.Open(Path.Combine(_directory, "d"), new ParquetDatasetOptions { Schema = schema, CaseInsensitiveNames = true });
            foreach (int threads in (int[])[1, 4])
            {
                ParquetReadOptions plain = new() { MaxDegreeOfParallelism = threads };
                using ParquetDatasetReader without = dataset.OpenReader(plain), with = dataset.OpenReader(plain with { KeepDictionaries = Strings });
                List<RecordBatch> expected = [.. without.ReadBatches()], read = [.. with.ReadBatches()];
                Assert.Equal(expected.SelectMany(Values), read.SelectMany(Values));
                Assert.Equal(1800, read.Sum(static b => b.Length));
                if (text is StringViewType) Assert.All(read, static b => Assert.IsType<DictionaryArray>(b.Column(1)));
                foreach (RecordBatch batch in (RecordBatch[])[.. expected, .. read]) batch.Dispose();
            }
        }
    }

    // The rows as text, whatever layout a column comes in.
    private static IEnumerable<string> Values(RecordBatch batch) => Enumerable.Range(0, batch.Length).Select(row => string.Join('|', batch.Arrays.Select(column => Value(column, row))));

    private static string Value(IArrowArray column, int row) => column switch
    {
        { } none when none.IsNull(row) => "~",
        DictionaryArray d => Value(d.Dictionary, ((Int32Array)d.Indices).GetValue(row)!.Value),
        StringViewArray s => s.GetString(row),
        StringArray s => s.GetString(row),
        LargeStringArray s => s.GetString(row),
        Int32Array n => $"{n.GetValue(row)}",
        Int64Array n => $"{n.GetValue(row)}",
        _ => throw new ArgumentException(column.Data.DataType.Name),
    };
}
