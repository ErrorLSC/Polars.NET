using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Linq;
using Kaminari.Sql;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari.Tests;

/// <summary>The rows of the shapes as files of every format, two files each, written once.</summary>
public sealed class ScannedRows : IDisposable
{
    public static readonly string[] Formats = ["parquet", "csv", "json", "ipc", "orc", "avro"];

    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-scan").FullName;
    private readonly HashSet<string> _written = [];

    /// <summary>The files of a format, written when first asked for.</summary>
    private void Written(string format)
    {
        lock (_written)
        {
            if (!_written.Add(format)) return;
            if (format == "xlsx")
            {
                Write(format, PathOf(format, "orders"), Rows.Orders);
                Write(format, PathOf(format, "customers"), Rows.Customers);
                return;
            }
            WriteTable(format, "orders", Rows.Orders);
            WriteTable(format, "customers", Rows.Customers);
            if (format != "csv") WriteTable(format, "baskets", Rows.Baskets); // (a CSV field holds no list)
        }
    }

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    /// <summary>A query over the rows of a format's files, with the engine's options.</summary>
    internal Query<T> Scan<T>(string format, string table, EngineOptions? options)
    {
        Written(format);
        return With(Scan<T>(format, PathOf(format, table)), options);
    }

    // (A query reads one workbook, not a directory of them.)
    private string PathOf(string format, string table) => format == "xlsx" ? Path.Combine(_directory, $"{table}.xlsx") : Path.Combine(_directory, format, table);

    internal static Query<T> With<T>(Query<T> query, EngineOptions? options) => new(new QueryProvider(((QueryProvider)query.Provider).Root, options), null);

    internal static Query<T> Scan<T>(string format, string path, Func<IQueryable<T>, IOrderedQueryable<T>>? sortedBy = null) => format switch
    {
        "parquet" => Query.ScanParquet<T>(path, sortedBy: sortedBy),
        "csv" => Query.ScanCsv<T>(path, sortedBy: sortedBy),
        "json" => Query.ScanJson<T>(path, sortedBy: sortedBy),
        "ipc" => Query.ScanIpc<T>(path, sortedBy: sortedBy),
        "orc" => Query.ScanOrc<T>(path, sortedBy: sortedBy),
        "avro" => Query.ScanAvro<T>(path, sortedBy: sortedBy),
        "xlsx" => Query.ScanExcel<T>(path, sortedBy: sortedBy),
        "sql" => OfSql<T>(path),
        _ => throw new ArgumentOutOfRangeException(nameof(format), format, null),
    };

    // Parquet files as a table without a row type, a view over it that names its columns otherwise, and a query over that: three plans, one within the other.
    private static Query<T> OfSql<T>(string path)
    {
        SqlCatalog catalog = new();
        catalog.Add("files", Query.ScanParquet(path));
        string[] names = [.. typeof(T).GetProperties().Select(static p => p.Name)];
        // (Names are text, not values: put together before they are a query's.)
        string renamed = $"SELECT {string.Join(", ", names.Select(static n => $"\"{n}\" AS \"c_{n}\""))} FROM files";
        string back = $"SELECT {string.Join(", ", names.Select(static n => $"r.\"c_{n}\" AS \"{n}\""))} FROM renamed AS r";
        catalog.Add("renamed", catalog.Query(renamed));
        return catalog.Query(back).As<T>();
    }

    private void WriteTable<T>(string format, string table, T[] rows)
    {
        string folder = Directory.CreateDirectory(Path.Combine(_directory, format, table)).FullName;
        foreach (var (f, some) in rows.Chunk(rows.Length / 2 + 7).Index()) Write(format, Path.Combine(folder, $"{f}.{format}"), some);
    }

    internal static void Write<T>(string format, string path, T[] rows)
    {
        switch (format)
        {
            case "parquet" or "sql":
            {
                using ParquetWriter<T> writer = ParquetWriter<T>.Create(path, new ParquetWriteOptions { RowGroupRows = 100 });
                writer.WriteRows(rows);
                break;
            }
            case "csv":
            {
                using CsvWriter<T> writer = CsvWriter<T>.Create(path);
                writer.WriteRows(rows);
                break;
            }
            case "json":
            {
                using JsonWriter<T> writer = JsonWriter<T>.Create(path);
                writer.WriteRows(rows);
                break;
            }
            case "ipc":
            {
                using IpcWriter<T> writer = IpcWriter<T>.Create(path);
                writer.WriteRows(rows);
                break;
            }
            case "avro":
            {
                using AvroWriter<T> writer = AvroWriter<T>.Create(path);
                writer.WriteRows(rows);
                break;
            }
            case "xlsx":
                rows.AsQuery().WriteExcel(path);
                break;
            case "orc":
            {
                using ArrowRowBuilder<T> builder = new();
                builder.AppendRange(rows);
                using RecordBatch batch = builder.ExportBatch();
                using FileStream file = File.Create(path);
                using OrcWriter writer = OrcWriter.Create(file, batch.Schema);
                writer.Write(batch);
                writer.Complete();
                break;
            }
        }
    }
}

/// <summary>
/// Every shape over files of a format: the rows LINQ to Objects gives of the objects written, and refused is what is refused over rows in memory.
/// A class a format, for they run side by side.
/// </summary>
public abstract class ScanShapes(ScannedRows rows, string format) : IClassFixture<ScannedRows>
{
    [Fact]
    public void TheShapes_GiveTheSameFromFiles()
    {
        List<string> failures = [];
        foreach (string name in ShapeTests.Names)
        {
            try
            {
                ShapeTests.Check(name, options => rows.Scan<Order>(format, "orders", options), options => rows.Scan<Customer>(format, "customers", options),
                    format is "csv" or "xlsx" ? null : options => rows.Scan<Basket>(format, "baskets", options));
            }
            catch (Exception e)
            {
                failures.Add($"{name}: {(e.ToString() is { Length: > 900 } text ? text[..900] : e.ToString())}");
            }
        }
        Assert.True(failures.Count == 0, $"{failures.Count} shapes fail:\n{string.Join("\n\n", failures)}");
    }
}

public sealed class ParquetScanShapes(ScannedRows rows) : ScanShapes(rows, "parquet");

public sealed class CsvScanShapes(ScannedRows rows) : ScanShapes(rows, "csv");

public sealed class JsonScanShapes(ScannedRows rows) : ScanShapes(rows, "json");

public sealed class IpcScanShapes(ScannedRows rows) : ScanShapes(rows, "ipc");

public sealed class OrcScanShapes(ScannedRows rows) : ScanShapes(rows, "orc");

public sealed class AvroScanShapes(ScannedRows rows) : ScanShapes(rows, "avro");

public sealed class ExcelScanShapes(ScannedRows rows) : ScanShapes(rows, "xlsx");

/// <summary>Over SQL queries as rows of a type: what follows them in LINQ is planned with them, and gives what it gives over the files.</summary>
public sealed class SqlShapes(ScannedRows rows) : ScanShapes(rows, "sql");
