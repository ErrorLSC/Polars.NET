using System.Diagnostics.CodeAnalysis;
using System.IO.Compression;
using System.Reflection;
using System.Text.Json.Serialization;
using Apache.Arrow;
using Kaminari.Linq;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>The rows of queries written to files, read again.</summary>
public sealed class WriteTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-writes").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private string At(string name) => Path.Combine(_directory, name);

    /// <summary>The formats that are both written and scanned.</summary>
    public static TheoryData<string> Formats => ["parquet", "csv", "json", "ipc", "avro"];

    private static long Write<T>(IQueryable<T> query, string format, string path) => format switch
    {
        "parquet" => query.WriteParquet(path),
        "csv" => query.WriteCsv(path),
        "json" => query.WriteJson(path),
        "ipc" => query.WriteIpc(path),
        "avro" => query.WriteAvro(path),
        _ => throw new ArgumentOutOfRangeException(nameof(format), format, null),
    };

    private static Task<long> WriteAsync<T>(IQueryable<T> query, string format, string path, CancellationToken cancellationToken = default) => format switch
    {
        "parquet" => query.WriteParquetAsync(path, cancellationToken: cancellationToken),
        "csv" => query.WriteCsvAsync(path, cancellationToken: cancellationToken),
        "json" => query.WriteJsonAsync(path, cancellationToken: cancellationToken),
        "ipc" => query.WriteIpcAsync(path, cancellationToken: cancellationToken),
        "avro" => query.WriteAvroAsync(path, cancellationToken: cancellationToken),
        _ => throw new ArgumentOutOfRangeException(nameof(format), format, null),
    };

    private static long WriteDataset<T>(IQueryable<T> query, string format, string path, DatasetWriteOptions dataset) => format switch
    {
        "parquet" => query.WriteParquetDataset(path, dataset: dataset).Files.Sum(static f => f.Rows),
        "csv" => query.WriteCsvDataset(path, dataset: dataset).Files.Sum(static f => f.Rows),
        "json" => query.WriteJsonDataset(path, dataset: dataset).Files.Sum(static f => f.Rows),
        "ipc" => query.WriteIpcDataset(path, dataset: dataset).Files.Sum(static f => f.Rows),
        "avro" => query.WriteAvroDataset(path, dataset: dataset).Files.Sum(static f => f.Rows),
        _ => throw new ArgumentOutOfRangeException(nameof(format), format, null),
    };

    // What every format holds.
    public enum Side { Buy, Sell = 7, None }

    public sealed record Trade(int Id, long Volume, short Small, byte Tiny, uint U, ulong Big, sbyte Signed, float Ratio, double Price, decimal Amount, bool Paid, string? Note, char Mark, DateOnly Day,
        DateTime At, DateTimeOffset Seen, TimeOnly Clock, TimeSpan Took, Guid Ref, Side Side, int? Lots, Guid? Parent, Side? Other);

    private static readonly Trade[] Trades = [.. Enumerable.Range(0, 3000).Select(static i =>
    {
        Random random = new(i);
        byte[] bytes = new byte[16];
        random.NextBytes(bytes);
        return new Trade(i, i * 10_000_000_000L, (short)-i, (byte)i, uint.MaxValue - (uint)i, (ulong)i << 40, (sbyte)(i % 100), i / 4f, i * 0.25, i * 1.01m, i % 3 == 0, i % 5 == 0 ? null : i % 7 == 0 ? "" : $"note, \"{i}\"", (char)('a' + i % 26),
            new DateOnly(2024, 1, 1).AddDays(i % 900), new DateTime(2024, 1, 1).AddSeconds(i * 1001), new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero).AddMinutes(i), new TimeOnly(i % 24, i % 60, i % 60),
            TimeSpan.FromMilliseconds(i * 7), new Guid(bytes), (i % 3) switch { 0 => Side.Buy, 1 => Side.Sell, _ => Side.None }, i % 4 == 0 ? null : i, i % 6 == 0 ? null : new Guid(bytes), i % 9 == 0 ? null : Side.Sell);
    })];

    [Theory]
    [MemberData(nameof(Formats))]
    public async Task WhatATypeWrites_ItReadsAgain(string format)
    {
        IQueryable<Trade> query = Trades.AsQuery().Where(static t => t.Id % 7 != 3).OrderByDescending(static t => t.Id);
        Trade[] expected = [.. Trades.Where(static t => t.Id % 7 != 3).Reverse()];
        Assert.Equal(expected.Length, Write(query, format, At("a")));
        Assert.Equal(expected, ScannedRows.Scan<Trade>(format, At("a")).ToList());
        Assert.Equal(expected.Length, await WriteAsync(query, format, At("b")));
        Assert.Equal(expected, ScannedRows.Scan<Trade>(format, At("b")).ToList());
        // Nothing beside the files.
        Assert.Equal(["a", "b"], Directory.GetFileSystemEntries(_directory).Select(Path.GetFileName).Order());
    }

    /// <summary>Every shape whose rows a format holds, written and read again as the rows they are.</summary>
    [Theory]
    [MemberData(nameof(Formats))]
    public void TheShapes_ComeBack(string format)
    {
        MethodInfo again = typeof(WriteTests).GetMethod(nameof(Again), BindingFlags.NonPublic | BindingFlags.Instance)!;
        List<string> failures = [], refused = [];
        int ran = 0;
        IEnumerable<(string Name, bool Ordered, Func<object?> Query)> shapes =
        [
            .. Shapes.All.Select(static s => (s.Name, s.Ordered, (Func<object?>)(() => s.Query(Rows.Orders.AsQuery(), Rows.Customers.AsQuery())))),
            .. Shapes.Lists.Select(static s => (s.Name, s.Ordered, (Func<object?>)(() => s.Query(Rows.Baskets.AsQuery())))),
        ];
        foreach (var (name, ordered, shape) in shapes)
        {
            try
            {
                IQueryable? query;
                List<string> expected;
                try
                {
                    query = shape() as IQueryable;
                    if (query is null) continue;
                    expected = ShapeText.Of(query, ordered);
                }
                catch (QueryRefusedException)
                {
                    continue;
                }
                if (query.ElementType == typeof(object) || query.ElementType.IsInterface) continue; // (written as the rows they are: ACast_IsWrittenAsTheRowsItIsOf)
                if (expected.Contains("null") && !query.ElementType.IsValueType && query.ElementType != typeof(string)) continue; // (a missing row is one of nulls)
                Assert.Equal(expected, ShapeText.Of(again.MakeGenericMethod(query.ElementType).Invoke(this, BindingFlags.DoNotWrapExceptions, null, [query, format, At("shape")], null), ordered));
                ran++;
            }
            catch (NotSupportedException e)
            {
                refused.Add($"{name}: {e.Message}");
            }
            catch (Exception e)
            {
                failures.Add($"{name}: {(e.ToString() is { Length: > 700 } text ? text[..700] : e.ToString())}");
            }
        }
        Assert.True(failures.Count == 0, $"{failures.Count} shapes fail, {ran} do not:\n{string.Join("\n\n", failures)}");
        Assert.True(refused.Count < (format == "csv" ? 120 : 30), $"{refused.Count} refused, {ran} not:\n{string.Join("\n", refused)}");
    }

    [Fact]
    public void ACast_IsWrittenAsTheRowsItIsOf()
    {
        Assert.Equal(500, Rows.Orders.AsQuery().Cast<object>().WriteParquet(At("o")));
        Assert.Equal(Rows.Orders, Query.ScanParquet<Order>(At("o")).ToList());
    }

    public sealed record Inner(Guid Key, int[] Counts);

    public sealed record Nested(int Id, Inner? In, List<Inner> Many, Dictionary<string, Guid> ByName, Dictionary<int, string> ByNumber, byte[]? Raw, string?[] Texts);

    private static string Text(Nested n) => $"{n.Id} {Of(n.In)} [{string.Join(";", n.Many.Select(Of))}] {string.Join(";", n.ByName)} {string.Join(";", n.ByNumber)} {(n.Raw is null ? "null" : Convert.ToHexString(n.Raw))} {string.Join(";", n.Texts.Select(static t => t ?? "null"))}";

    private static string Of(Inner? i) => i is null ? "null" : $"({i.Key} {string.Join(",", i.Counts)})";

    /// <summary>What lies inside of rows, Guids there too.</summary>
    [Theory]
    [InlineData("parquet")]
    [InlineData("json")]
    [InlineData("ipc")]
    [InlineData("avro")]
    public void NestedRows_ComeBack(string format)
    {
        Guid Key(int i) => new(i, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11);
        Nested[] rows = [.. Enumerable.Range(0, 50).Select(i => new Nested(i, i % 4 == 0 ? null : new(Key(i), [i, -i]), [.. Enumerable.Range(0, i % 3).Select(k => new Inner(Key(k), [.. Enumerable.Range(0, k)]))],
            new() { ["a"] = Key(i), ["b"] = Key(-i) }, new() { [i] = $"n{i}" }, i % 5 == 0 ? null : [(byte)i, 255], ["x", null]))];
        Assert.Equal(50, Write(rows.AsQuery().Where(static r => r.Id >= 0), format, At("n")));
        Assert.Equal(rows.Select(Text), ScannedRows.Scan<Nested>(format, At("n")).ToList().Select(Text));
    }

    public sealed record Written([property: JsonPropertyName("trade_id")] int Id, [property: JsonPropertyName("Price")] double Value, string Name);

    [Theory]
    [MemberData(nameof(Formats))]
    public void ColumnsAreNamed_AsTheMembers_OrAsTheyAreWritten_InTheirOrder(string format)
    {
        Written[] rows = [new(1, 2.5, "x"), new(2, 3.5, "y")];
        Write(rows.AsQuery(), format, At("w"));
        Query columns = format switch { "parquet" => Query.ScanParquet(At("w")), "csv" => Query.ScanCsv(At("w")), "json" => Query.ScanJson(At("w")), "ipc" => Query.ScanIpc(At("w")), _ => Query.ScanAvro(At("w")) };
        Assert.Equal(["trade_id", "Price", "Name"], columns.Schema.Select(static f => f.Name));
        Assert.Equal(rows, ScannedRows.Scan<Written>(format, At("w")).ToList());
        // One value each: a column named as that of such rows in memory.
        Write(rows.AsQuery().Select(static r => r.Id * 2), format, At("v"));
        columns = format switch { "parquet" => Query.ScanParquet(At("v")), "csv" => Query.ScanCsv(At("v")), "json" => Query.ScanJson(At("v")), "ipc" => Query.ScanIpc(At("v")), _ => Query.ScanAvro(At("v")) };
        Assert.Equal("value", Assert.Single(columns.Schema).Name);
        Assert.Equal([2, 4], ScannedRows.Scan<int>(format, At("v")).ToList());
    }

    public sealed record Twice([property: JsonPropertyName("B")] int A, int B);

    /// <summary>What cannot be written is told before a row is read or a file made, and a file there stays.</summary>
    [Fact]
    public void WhatCannotBeWritten_IsToldBeforeAnythingIsDone()
    {
        File.WriteAllText(At("there"), "as it was");
        int read = 0;
        IEnumerable<Nested> Rows()
        {
            read++;
            yield break;
        }
        Assert.Contains("'In'", Assert.Throws<NotSupportedException>(() => Rows().AsQuery().WriteCsv(At("there"))).Message, StringComparison.Ordinal);
        Assert.Contains("'In'", Assert.Throws<NotSupportedException>(() => Rows().AsQuery().WriteExcel(At("there"))).Message, StringComparison.Ordinal);
        Assert.Throws<QueryRefusedException>(() => Rows().AsQuery().GroupBy(static r => r.Id).WriteParquet(At("there")));
        Assert.Throws<QueryRefusedException>(() => Rows().AsQuery().Chunk(3).WriteParquet(At("there")));
        Assert.Contains("'B'", Assert.Throws<ArgumentException>(() => ((Twice[])[new(1, 2)]).AsQuery().WriteParquet(At("there"))).Message, StringComparison.Ordinal);
        Assert.Contains("WriteParquetDataset", Assert.Throws<IOException>(() => Rows().AsQuery().WriteParquet(_directory)).Message, StringComparison.Ordinal);
        Assert.Contains("Store", Assert.Throws<NotSupportedException>(() => Rows().AsQuery().WriteParquet("s3://bucket/a.parquet")).Message, StringComparison.Ordinal);
        Assert.Contains("AsQuery()", Assert.Throws<InvalidOperationException>(() => Rows().AsQueryable().WriteParquet(At("there"))).Message, StringComparison.Ordinal);
        Assert.Equal(0, read);
        Assert.Equal("as it was", File.ReadAllText(At("there")));
        Assert.Single(Directory.GetFileSystemEntries(_directory));
    }

    /// <summary>The query reads the very file it is written to: whole before, whole after, also where it fails or is cancelled midway.</summary>
    [Theory]
    [MemberData(nameof(Formats))]
    public async Task AFile_IsReplacedWhole_OrNotAtAll(string format)
    {
        string path = At("own");
        Write(Trades.AsQuery(), format, path);
        Assert.Equal(1000, Write(ScannedRows.Scan<Trade>(format, path).Where(static t => t.Id % 3 == 0), format, path));
        Assert.Equal(Trades.Where(static t => t.Id % 3 == 0), ScannedRows.Scan<Trade>(format, path).ToList());
        byte[] before = File.ReadAllBytes(path);

        static IEnumerable<Trade> Failing(Action midway)
        {
            for (int i = 0; i < 400_000; i++)
            {
                if (i == 300_000) midway();
                yield return Trades[i % Trades.Length];
            }
        }
        Assert.Equal("midway", Assert.Throws<InvalidOperationException>(() => Write(Failing(static () => throw new InvalidOperationException("midway")).AsQuery(), format, path)).Message);
        using CancellationTokenSource cancelled = new();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => WriteAsync(Failing(cancelled.Cancel).AsQuery(), format, path, cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => WriteAsync(Trades.AsQuery(), format, path, new CancellationToken(canceled: true)));
        Assert.Equal(before, File.ReadAllBytes(path));
        Assert.Single(Directory.GetFileSystemEntries(_directory));
    }

    [Fact]
    public void ALink_StaysOne()
    {
        if (OperatingSystem.IsWindows()) return; // (links need a privilege there)
        Trades.AsQuery().WriteParquet(At("real"));
        File.CreateSymbolicLink(At("link"), At("real"));
        Assert.Equal(10, Trades.AsQuery().Take(10).WriteParquet(At("link")));
        Assert.Equal(At("real"), new FileInfo(At("link")).LinkTarget);
        Assert.Equal(10, Query.ScanParquet<Trade>(At("real")).Count());
    }

    [Fact]
    public async Task AStream_StaysOpen_AndIsWrittenFromWhereItStands()
    {
        using MemoryStream stream = new();
        stream.Write("before:"u8);
        Assert.Equal(2, ((int[])[1, 2]).AsQuery().WriteCsv(stream, new() { IncludeHeader = false }));
        stream.Write("between:"u8);
        Assert.Equal(1, await ((int[])[3]).AsQuery().WriteJsonAsync(stream));
        Assert.Equal("before:1\n2\nbetween:{\"value\":3}\n", System.Text.Encoding.UTF8.GetString(stream.ToArray()));
    }

    [Fact]
    public void TextIsCompressed_AsThePathEnds_UnlessTheOptionsSay()
    {
        int[] rows = [1, 2];
        rows.AsQuery().WriteCsv(At("a.csv.gz"));
        rows.AsQuery().WriteJson(At("a.jsonl.gz"), new() { Compression = Compression.None });
        using StreamReader text = new(new GZipStream(File.OpenRead(At("a.csv.gz")), CompressionMode.Decompress));
        Assert.Equal("value\n1\n2\n", text.ReadToEnd());
        Assert.Equal("{\"value\":1}\n{\"value\":2}\n", File.ReadAllText(At("a.jsonl.gz")));
    }

    [Fact]
    public void ARowThatIsMissing_IsOneOfNulls()
    {
        Rows.Customers.AsQuery().LeftJoin(Rows.Orders.AsQuery().Where(static o => o.Id < 0), static c => c.Id, static o => o.Customer, static (c, o) => o).WriteCsv(At("m"), new() { IncludeHeader = false });
        Assert.All(File.ReadAllLines(At("m")), static line => Assert.Equal(new string(',', 10), line));
    }

    public sealed record Cell(int Id, string? Name, Guid Ref, DateOnly Day, double Price);

    [Fact]
    public async Task ASheet_IsWritten()
    {
        Cell[] rows = [new(1, "x", new Guid("00112233-4455-6677-8899-aabbccddeeff"), new(2026, 1, 2), 2.5), new(2, null, default, new(2026, 1, 3), 3)];
        Assert.Equal(2, rows.AsQuery().OrderBy(static r => r.Id).WriteExcel(At("s.xlsx"), new() { SheetName = "Rows" }));
        Assert.Equal(2, await rows.AsQuery().WriteExcelAsync(At("t.xlsx")));
        foreach (string name in (string[])["s.xlsx", "t.xlsx"])
        {
            using ExcelReader reader = ExcelReader.Open(At(name));
            Assert.Equal(["Id", "Name", "Ref", "Day", "Price"], reader.Schema.FieldsList.Select(static f => f.Name));
            using RecordBatch read = Assert.Single(reader.ReadBatches().ToList());
            Assert.Equal(["00112233-4455-6677-8899-aabbccddeeff", "00000000-0000-0000-0000-000000000000"], Enumerable.Range(0, read.Length).Select(row => ((StringArray)read.Column("Ref")).GetString(row)));
            Assert.Equal([new(2026, 1, 2), new(2026, 1, 3)], Enumerable.Range(0, read.Length).Select(row => ((Date32Array)read.Column("Day")).GetDateOnly(row)!.Value));
        }
    }

    /// <summary>A query without a type of rows, UUIDs among its columns, and what its files say again.</summary>
    [Theory]
    [MemberData(nameof(Formats))]
    public async Task AQueryOfSql_IsWritten(string format)
    {
        SqlCatalog catalog = new();
        catalog.Add("trades", Trades.AsQuery());
        Query query = catalog.Query("""SELECT "Id" AS id, "Ref" AS "Ref", "Price" * 2 AS twice, "Note" AS note FROM trades WHERE "Id" < 100 ORDER BY "Id" DESC""");
        string path = At("sql");
        long rows = format switch { "parquet" => query.WriteParquet(path), "csv" => await query.WriteCsvAsync(path), "json" => query.WriteJson(path), "ipc" => await query.WriteIpcAsync(path), _ => query.WriteAvro(path) };
        Assert.Equal(100, rows);
        Assert.Equal([.. Trades[..100].Reverse().Select(static t => new FromSql(t.Id, t.Ref, t.Price * 2, t.Note))], ScannedRows.Scan<FromSql>(format, path).ToList());
    }

    public sealed record FromSql(int Id, Guid Ref, double Twice, string? Note);

    [Theory]
    [MemberData(nameof(Formats))]
    public void ADataset_IsSplit_AndReadAgain(string format)
    {
        string path = At("set");
        IQueryable<Order> query = Rows.Orders.AsQuery().OrderBy(static o => o.Id);
        Assert.Equal(500, WriteDataset(query, format, path, new() { PartitionBy = ["Region"], MaxRowsPerFile = 40 }));
        Assert.Equal(["Region=east", "Region=middle", "Region=north", "Region=south", "Region=west"], Directory.GetDirectories(path).Select(Path.GetFileName).Order());
        Assert.Equal(Rows.Orders, ScannedRows.Scan<Order>(format, path).ToList().OrderBy(static o => o.Id));
        Assert.Throws<IOException>(() => WriteDataset(query, format, path, new()));
        // Its own files read and replaced.
        Assert.Equal(100, WriteDataset(ScannedRows.Scan<Order>(format, path).Where(static o => o.Id < 100), format, path, new() { ExistingData = ExistingData.ReplaceAll }));
        Assert.Single(Directory.GetFiles(path, "*", SearchOption.AllDirectories));
        Assert.Equal(Rows.Orders[..100], ScannedRows.Scan<Order>(format, path).ToList().OrderBy(static o => o.Id));
    }

    /// <summary>What a file declares of its rows' order is so: every shape that writes one, read and written once more with the order checked.</summary>
    [Fact]
    public void TheOrderDeclared_IsThatOfTheRows()
    {
        int sorted = 0;
        foreach (Shape shape in Shapes.All)
        {
            try
            {
                if (shape.Query(Rows.Orders.AsQuery(), Rows.Customers.AsQuery()) is not IQueryable query) continue;
                typeof(WriteTests).GetMethod(nameof(Again), BindingFlags.NonPublic | BindingFlags.Instance)!.MakeGenericMethod(query.ElementType)
                    .Invoke(this, BindingFlags.DoNotWrapExceptions, null, [query, "parquet", At("o")], null);
            }
            catch (NotSupportedException)
            {
                continue;
            }
            catch (ArgumentException)
            {
                // (Written, and no rows of its type to be read as: a cast.)
            }
            using ParquetFile file = ParquetFile.Open(At("o"));
            if (file.Metadata.FileOrder.Count == 0) continue;
            sorted++;
            using ParquetReader reader = file.OpenReader(new ParquetReadOptions());
            ParquetWriter.Write(new MemoryStream(), reader.Schema, reader.ReadBatches().DisposeEach(), new() { SortingColumns = file.Metadata.FileOrder, VerifySortingColumns = true });
        }
        Assert.InRange(sorted, 20, 400);
    }

    /// <summary>SQL's order of floating-point numbers, NaN and nulls among them, in either direction, is what a check of the file finds.</summary>
    [Theory]
    [InlineData("v")]
    [InlineData("v DESC")]
    [InlineData("v NULLS FIRST, n DESC")]
    [InlineData("v DESC NULLS LAST, n")]
    [InlineData("n DESC NULLS FIRST, v DESC")]
    public void AnOrderOfSql_IsDeclaredAsItIs(string order)
    {
        double?[] values = [null, double.NaN, -0.0, 0.0, 1.5, double.PositiveInfinity, double.NegativeInfinity, -2];
        SqlCatalog catalog = new();
        catalog.Add("t", Enumerable.Range(0, 400).Select(i => new { v = values[i * 7 % 8], n = i % 9 == 0 ? null : $"n{i % 11}" }).ToArray().AsQuery());
        catalog.Query("SELECT v, n FROM t ORDER BY " + order).WriteParquet(At("f"), new() { RowGroupRows = 50 });
        using ParquetFile file = ParquetFile.Open(At("f"));
        Assert.Equal(order.Split(',').Length, file.Metadata.FileOrder.Count);
        using ParquetReader reader = file.OpenReader(new ParquetReadOptions());
        ParquetWriter.Write(new MemoryStream(), reader.Schema, reader.ReadBatches().DisposeEach(), new() { SortingColumns = file.Metadata.FileOrder, VerifySortingColumns = true });
        catalog.Add("f", Query.ScanParquet(At("f")));
        List<(double?, string?)> Asked(string table) => catalog.Query("SELECT v, n FROM " + table + " ORDER BY " + order + (order.Contains(',') ? "" : ", n")).ToList<(double?, string?)>();
        Assert.Equal(Asked("t").Select(static r => $"{r}"), Asked("f").Select(static r => $"{r}"));
    }

    public sealed record Reading(int Sensor, DateTime Time, double Value, string? Note);

    // Few sensors: row groups and files meet at equal ones, where statistics say no more.
    private static readonly Reading[] Readings = [.. Enumerable.Range(0, 20_000).Select(static i => new Reading(i / 9000, new DateTime(2026, 1, 1).AddSeconds(i % 9000 * 7), i % 50 == 0 ? double.NaN : i * 0.5, i % 3 == 0 ? null : $"n{i % 5}"))];

    private static int[] Leaned<T>(IQueryable<T> query)
    {
        PlannedRows planned = Kaminari.Sazanami.Concurrency.DualMode.Sync(AsyncQueryExtensions.Of(query).PlannedAsync(false, default));
        return [.. PlanRun.Create(planned.Plan, planned.Sources, null, planned.InOrder).LeansOn];
    }

    /// <summary>A file and a dataset say the order of all their rows by all the keys, so that a query over them sorts nothing again.</summary>
    [Fact]
    public void WrittenInOrder_ReadWithoutASort()
    {
        IQueryable<Reading> query = Readings.Reverse().ToArray().AsQuery().OrderBy(static r => r.Sensor).ThenByDescending(static r => r.Time);
        Reading[] expected = [.. Readings.OrderBy(static r => r.Sensor).ThenByDescending(static r => r.Time)];
        ParquetSortingColumn[] keys = [new("Sensor", nullsFirst: true), new("Time", descending: true)];
        query.WriteParquet(At("one"), new() { RowGroupRows = 1000 });
        using (ParquetFile file = ParquetFile.Open(At("one"))) Assert.Equal(keys, file.Metadata.FileOrder);
        IReadOnlyList<ParquetWrittenFile> files = query.WriteParquetDataset(At("many"), new() { RowGroupRows = 1000 }, new() { MaxRowsPerFile = 3000 }).Files;
        Assert.Equal(7, files.Count);
        foreach (string path in (string[])[At("one"), At("many")])
        {
            Query<Reading> scan = Query.ScanParquet<Reading>(path);
            using (ParquetDataset dataset = ParquetDataset.Open(path)) Assert.Equal(keys, dataset.CheckedOrder);
            IQueryable<Reading> again = scan.OrderBy(static r => r.Sensor).ThenByDescending(static r => r.Time);
            Assert.Equal([0], Leaned(again));
            Assert.Equal(expected.Select(static r => r.ToString()), again.ToList().Select(static r => r.ToString()));
        }
        // One more behind them, of rows that belong before: only the order of all is lost.
        Readings.AsQuery().Take(10).OrderBy(static r => r.Sensor).ThenByDescending(static r => r.Time).WriteParquetDataset(At("many"), dataset: new() { ExistingData = ExistingData.Append, FileName = static _ => "z.parquet" });
        using (ParquetDataset dataset = ParquetDataset.Open(At("many"))) Assert.Empty(dataset.CheckedOrder);
    }

    /// <summary>Partitions gather their rows in the order they come, also where little memory closes their files early.</summary>
    [Fact]
    public void TheFilesOfPartitions_AreInOrder()
    {
        IReadOnlyList<ParquetWrittenFile> files = Readings.AsQuery().OrderBy(static r => r.Note).ThenBy(static r => r.Time).ThenBy(static r => r.Sensor)
            .WriteParquetDataset(At("parts"), new() { VerifySortingColumns = false, RowGroupRows = 500 }, new() { PartitionBy = ["Sensor"], MemoryBudget = 1 << 16 }).Files;
        Assert.InRange(files.Count, 3, 10_000);
        foreach (ParquetWrittenFile written in files)
        {
            using ParquetFile file = ParquetFile.Open(Path.Combine(Directory.GetCurrentDirectory(), written.Path));
            Assert.Equal(["Note", "Time"], file.Metadata.FileOrder.Select(static k => k.Path[0]));
            using ParquetReader reader = file.OpenReader(new ParquetReadOptions());
            ParquetWriter.Write(new MemoryStream(), reader.Schema, reader.ReadBatches().DisposeEach(), new() { SortingColumns = file.Metadata.FileOrder, VerifySortingColumns = true });
        }
    }

    private IQueryable<T> Again<T>(IQueryable<T> query, string format, string path)
    {
        Write(query, format, path);
        return ScannedRows.Scan<T>(format, path);
    }
}
