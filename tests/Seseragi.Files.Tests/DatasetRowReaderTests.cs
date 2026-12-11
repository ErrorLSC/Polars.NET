using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests;

/// <summary>
/// The typed dataset readers of every format (<see cref="DatasetRowReader{T}"/>): without a predicate they tell whether
/// they filter exactly as their dataset reader does (an options' filter not applied: not exactly); with one, exactly.
/// </summary>
public sealed class DatasetRowReaderTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("seseragi-dataset-rows-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    public sealed record Row(long Id, string Text);

    public static TheoryData<string> Formats => ["parquet", "csv", "json", "ipc", "avro"];

    private static readonly Row[] Rows = [.. Enumerable.Range(0, 100).Select(i => new Row(i, $"row {i}"))];

    // Id >= 30: a filter of the options, applied only with FilterRows.
    private static readonly ScalarExpr Filter =
        ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewColumn("Id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(30)));

    private DatasetRowReader<Row> Open(string format, string path, System.Linq.Expressions.Expression<Func<Row, bool>>? where, bool filterRows) => format switch
    {
        "parquet" => ParquetDataset.Open(path).OpenReader(where, new ParquetReadOptions { Filter = Filter, FilterRows = filterRows }),
        "csv" => CsvDataset.Open(path).OpenReader(where, new CsvReadOptions { Filter = Filter, FilterRows = filterRows }),
        "json" => JsonDataset.Open(path).OpenReader(where, new JsonReadOptions { Filter = Filter, FilterRows = filterRows }),
        "ipc" => IpcDataset.Open(path).OpenReader(where, new IpcReadOptions { Filter = Filter, FilterRows = filterRows }),
        _ => AvroDataset.Open(path).OpenReader(where, new AvroReadOptions { Filter = Filter, FilterRows = filterRows }),
    };

    private string Write(string format)
    {
        string path = Path.Combine(_root, format);
        switch (format)
        {
            case "parquet": ParquetDatasetWriter.WriteRows(path, Rows); break;
            case "csv": CsvDatasetWriter.WriteRows(path, Rows); break;
            case "json": JsonDatasetWriter.WriteRows(path, Rows); break;
            case "ipc": IpcDatasetWriter.WriteRows(path, Rows); break;
            default: AvroDatasetWriter.WriteRows(path, Rows); break;
        }
        return path;
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void WithoutAPredicate_FiltersExactlyAsTheDatasetReaderTells(string format)
    {
        string path = Write(format);
        using (DatasetRowReader<Row> loose = Open(format, path, null, filterRows: false))
        {
            Assert.False(loose.FiltersExactly); // the options' filter does nothing without FilterRows
            Assert.Equal(100, loose.ReadRows().Count());
        }
        using (DatasetRowReader<Row> applied = Open(format, path, null, filterRows: true))
        {
            Assert.True(applied.FiltersExactly);
            Assert.Equal(70, applied.ReadRows().Count());
        }
        using DatasetRowReader<Row> predicate = Open(format, path, r => r.Id < 50, filterRows: false);
        Assert.True(predicate.FiltersExactly);
        Assert.Equal(Enumerable.Range(30, 20).Select(i => (long)i), predicate.ReadRows().Select(r => r.Id).Order());
    }
}
