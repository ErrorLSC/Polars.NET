# Kaminari.Seseragi.Files

File formats read and written in managed .NET as Apache Arrow record batches in native memory, or as rows of your own
types. No native library. [Polars.NET](https://www.nuget.org/packages/Polars.NET) reads and writes files with it; it
also works on its own.

| Format | Read | Write |
|---|---|---|
| Parquet | yes | yes |
| CSV | yes | yes |
| JSON (lines and documents) | yes | yes |
| Arrow IPC / Feather | yes | yes |
| Avro | yes | yes |
| Excel | xlsx, xlsb, xls, ods | xlsx |
| ORC | yes | through `Kaminari.Seseragi.Lakehouse` (Iceberg) |

Files are decoded and encoded on several threads. Readers and writers come in blocking and asynchronous forms.

```csharp
using Apache.Arrow;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Parquet;

// Rows of a type, written and read back with a filter.
CsvWriter.WriteRows("trades.csv", [new Trade(1, "ABC", 10.5), new Trade(2, "XYZ", 99.0)]);

using CsvReader<Trade> trades = CsvReader<Trade>.Open("trades.csv", t => t.Price > 50);
foreach (Trade trade in trades.ReadRows()) Console.WriteLine(trade);

// CSV to Parquet, one record batch at a time; a failure leaves no partial file.
using CsvReader csv = CsvReader.Open("trades.csv");
ParquetWriter.Write("trades.parquet", csv.Schema, Released(csv.ReadBatches()));

// A batch read is the caller's: released here once it is written.
static IEnumerable<RecordBatch> Released(IEnumerable<RecordBatch> batches)
{
    foreach (RecordBatch batch in batches)
        using (batch) yield return batch;
}

public record Trade(int Id, string Symbol, double Price);
```

## Links

* Documentation: <https://errorlsc.github.io/Polars.NET>
* Source and issues: <https://github.com/ErrorLSC/Polars.NET>
