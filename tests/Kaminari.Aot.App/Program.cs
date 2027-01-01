using System.Runtime.CompilerServices;
using Kaminari;
using Kaminari.Linq;
using Kaminari.Linq.Windows;
using Kaminari.Sazanami;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Sql;

// "plans <tables> <queries> <output>": the plans of SQL texts, a file each (SqlPlans).
if (args is ["plans", var tables, var queries, var output])
{
    foreach (var (name, text) in SqlPlans.All(tables, queries)) File.WriteAllText(Path.Combine(output, name), text);
    return 0;
}

// "engine <directory>": what the managed engine makes of SQL over a Parquet file it writes there (EngineQueries).
if (args is ["engine", var scratch])
{
    Console.Write(EngineQueries.Run(scratch));
    return 0;
}

// "shapes": what each LINQ query of Kaminari.Tests gives (ShapeRuns).
if (args is ["shapes"])
{
    foreach (var (name, text) in ShapeRuns.All()) Console.WriteLine($"{name}\t{text}");
    return 0;
}

// Prints a line per check, "ok <name>" or "FAILED <name>: <why>"; the exit code is the number of failures.
string directory = args[0];
int failures = 0;
Trade[] trades =
[
    new(1, 2.5, 3.25m, new DateTime(2026, 1, 2, 3, 4, 5), "text", true, 5, Side.Sell),
    new(2, 0, 0, DateTime.UnixEpoch, null, false, null, Side.Buy),
];
Order[] orders =
[
    new(1, new("a", 1.5), [new("b", 2), new("c", null)], ["x", "y"], new() { ["k"] = 7 }, [1, 2, 3], Side.Sell, new() { X = 1, Y = 2 }),
    new(2, null, [], [], [], [], null, default),
];

Check("no dynamic code", () => Same(false, RuntimeFeature.IsDynamicCodeSupported));
Check("rows", () => SameRows(trades, InMemory(trades)));
Check("a method generated code cannot name", () =>
{
    foreach (var (name, query) in Kaminari.Tests.UserMethods.ThroughDelegates)
    {
        string why = "";
        try
        {
            query(Kaminari.Tests.UserMethods.Items.AsQuery()).ToList();
        }
        catch (NotSupportedException e)
        {
            why = e.Message;
        }
        if (!why.Contains("no code was generated for it", StringComparison.Ordinal)) throw new InvalidDataException($"{name}: {why}");
    }
});
Check("nested rows", () => Same(Text(orders), Text(InMemory(orders))));
Check("init-only, private and required members", () =>
{
    Settable read = InMemory([Settable.Of(1, "b", "c")])[0];
    Same((1, "b", "c"), (read.A, read.B, read.C));
});
Check("CSV", () => SameRows(trades, RoundTrip("t.csv", trades, (p, r) => CsvWriter.WriteRows(p, r), p => CsvReader.ReadList<Trade>(p))));
Check("JSON", () => Same(Text(orders), Text(RoundTrip("o.json", orders, (p, r) => JsonWriter.WriteRows(p, r), p => JsonReader.ReadList<Order>(p)))));
Check("Parquet", () => Same(Text(orders), Text(RoundTrip("o.parquet", orders, (p, r) => ParquetWriter.WriteRows(p, r), p => ParquetFile.ReadList<Order>(p)))));
Check("Parquet, filtered", () => SameRows([trades[1]], RoundTrip("t.parquet", trades, (p, r) => ParquetWriter.WriteRows(p, r), p => ParquetFile.ReadList<Trade>(p, t => t.Id > 1))));
Check("IPC", () => Same(Text(orders), Text(RoundTrip("o.arrow", orders, (p, r) => IpcWriter.WriteRows(p, r), p => IpcFile.ReadList<Order>(p)))));
Check("Avro", () => Same(Text(orders), Text(RoundTrip("o.avro", orders, (p, r) => AvroWriter.WriteRows(p, r), p => AvroReader.ReadList<Order>(p)))));

// This app runs without ICU (InvariantGlobalization), where .NET gives every text back as it is: refused, not wrong.
Check("normalization without ICU", () =>
{
    IQueryable<string> notes = trades.AsQuery().Select(static t => (t.Note ?? "").Normalize());
    try
    {
        notes.ToList();
    }
    catch (NotSupportedException e) when (e.Message.Contains("InvariantGlobalization"))
    {
        return;
    }
    throw new InvalidDataException("not refused");
});

// Types without the mark: a refusal that names it, whichever way they come.
Check("unmarked rows written", () => Refused("Unmarked", "written", () => new ArrowRowBuilder<Unmarked>().Dispose()));
Check("unmarked rows to CSV", () => Refused("Unmarked", "written", () => CsvWriter.WriteRows(Path.Combine(directory, "u.csv"), [new Unmarked(1, null)])));
Check("unmarked rows to JSON", () => Refused("Unmarked", "written", () => JsonWriter.WriteRows(Path.Combine(directory, "u.json"), [new Unmarked(1, null)])));
Check("unmarked nested rows read", () => Refused("Unmarked", "read", () => ParquetFile.ReadList<Unmarked>(Path.Combine(directory, "o.parquet"))));
Check("SQL parameters", SqlParameters);
Check("as-of joins", AsOfJoins);
Check("window functions", WindowFunctions);
Check("queries written", QueriesWritten);
Check("frames", Frames);
return failures;

// Rows in memory, of types a query or a column alone names.
void Frames()
{
    using DataFrame<Trade> all = DataFrame.From(trades);
    SameRows(trades, all.ToList());
    Same(trades[1], all[^1]);
    using var some = all.Where(static t => t.Id > 1).Select(static t => new { t.Id, t.Fee }).ToDataFrame();
    Same((2, 1), (some[0].Id, (int)some.RowCount));
    using DataFrame untyped = all.Sql("SELECT Id, Fee, {'text': Note, 'Number': Id} AS tag FROM self ORDER BY Id").ToDataFrame();
    Same((short)1, untyped.Column<short>("Id")[0]);
    Same("text", untyped.Column<Tagged>("tag")[0].Text);
    Same(typeof(decimal), TableSchema.From<Trade>()["fee"].Type);
    Same("│   2 │            0.00 │ {text: null, Number: 2}        │", untyped.ToString().Split('\n')[5]);
    using (var reader = all.ToDataReader())
    using (DataFrame read = DataFrame.FromReader(reader)) Same(trades[0].Fee, read.Column<decimal>("Fee")[0]);
    ColumnSummary fee = untyped.Summarize()[1];
    Same(("Fee", 2, "0", "3.25", 1.625), (fee.Name, fee.Count, fee.Min, fee.Max, fee.Mean));
    // Counted by types no query names: a value of its own, and one that may be null.
    Same((Side.Sell, 1), (all.Select(static t => t.Side).ValueCounts()[0].Value, (int)all.Select(static t => t.Side).ValueCounts()[0].Count));
    Same(1L, all.Select(static t => new { t.Open, t.Side }).ValueCounts()[1].Count);
    Same("5, ", string.Join(", ", all.Select(static t => t.Lots).ValueCounts().ToList().Select(static c => c.Value)));
}

// The columns are made of types a query alone names, and written and read in every format; files in order say so.
void QueriesWritten()
{
    Guid key = new("00112233-4455-6677-8899-aabbccddeeff");
    foreach (string format in (string[])["parquet", "csv", "json", "ipc", "avro", "xlsx"])
    {
        string path = Path.Combine(directory, $"query.{format}");
        var query = trades.AsQuery().OrderByDescending(static t => t.Id).Select(t => new { t.Id, t.Side, Key = key, t.Fee, Named = new Tagged(t.Note, t.Id) }).Select(static r => new { r.Id, r.Side, r.Key, r.Fee, r.Named.Text });
        long rows = format switch
        {
            "parquet" => query.WriteParquet(path),
            "csv" => query.WriteCsv(path),
            "json" => query.WriteJson(path),
            "ipc" => query.WriteIpc(path),
            "xlsx" => query.WriteExcel(path),
            _ => query.WriteAvro(path),
        };
        Same(2L, rows);
        Query<Said> read = format switch
        {
            "parquet" => Query.ScanParquet<Said>(path),
            "csv" => Query.ScanCsv<Said>(path),
            "json" => Query.ScanJson<Said>(path),
            "ipc" => Query.ScanIpc<Said>(path),
            "xlsx" => Query.ScanExcel<Said>(path),
            _ => Query.ScanAvro<Said>(path),
        };
        Same($"{new Said(2, Side.Buy, key, 0, null)} {new Said(1, Side.Sell, key, 3.25m, "text")}",
            string.Join(' ', read));
    }
    string written = Path.Combine(directory, "written");
    trades.AsQuery().Select(static t => new Tagged(t.Note, t.Id)).WriteJson(written);
    Same("{\"text\":\"text\",\"Number\":1}\n{\"text\":null,\"Number\":2}\n", File.ReadAllText(written));
    Same(2, trades.AsQuery().WriteParquetDataset(Path.Combine(directory, "set"), dataset: new() { PartitionBy = ["Side"] }).Files.Count);
}

// The condition of an as-of join is taken apart where it is written, and keys, tests and pairs are made of it.
void WindowFunctions()
{
    var query = from t in trades.AsQuery()
                let w = Window.OrderByDescending(t.Id)
                orderby t.Id
                select new { t.Id, Number = Window.RowNumber().Over(w), Far = (t.Price - t.Price.Average()).Over(t.Side), Total = t.Price.Sum().Over(w.Rows(-1, 0)), Before = t.Note.Lag(1, "none").Over(w), Share = t.Price / t.Price.Sum() };
    Same("{ Id = 1, Number = 2, Far = 0, Total = 2.5, Before = , Share = 1 } { Id = 2, Number = 1, Far = 0, Total = 0, Before = none, Share = 0 }", string.Join(' ', query.ToList()));
}

static void AsOfJoins()
{
    (int Id, string Of, DateTime At)[] asked = [(1, "a", new(2026, 1, 1, 10, 0, 0)), (2, "b", new(2026, 1, 1, 10, 0, 0)), (3, "a", new(2026, 1, 1, 18, 0, 0))];
    Leg?[] legs = [new("a", 9), new("a", 11), new("b", 12)];
    var given = legs.Select(static l => new { l!.Name, At = new DateTime(2026, 1, 1).AddHours(l.Ratio!.Value), l.Ratio });
    (string Of, DateTime At, int Hour)[] tuples = [.. given.Select(static g => (g.Name, g.At, g.At.Hour))];
    TimeSpan most = TimeSpan.FromHours(3);
    Same("1:9 2: 3:11", string.Join(' ', asked.AsQuery().AsOfLeftJoin(given, (t, q) => t.Of == q.Name && t.At >= q.At, (t, q) => new { t.Id, Ratio = q == null ? null : q.Ratio }).ToList().Select(static r => $"{r.Id}:{r.Ratio}")));
    Same("1:9", string.Join(' ', asked.AsQuery().AsOfJoin(given, (t, q) => t.Of == q.Name && t.At >= q.At && t.At - q.At <= most && q.Ratio > 1).ToList().Select(static p => $"{p.Outer.Id}:{p.Inner.Ratio}")));
    Same("1:9 2:0 3:11", string.Join(' ', asked.AsQuery().AsOfLeftJoin(tuples, (t, q) => t.Of == q.Of && t.At >= q.At && q.Hour > 1).ToList().Select(static p => $"{p.Outer.Id}:{p.Inner.Hour}")));
    Same("2:12", string.Join(' ', asked.AsQuery().AsOfLeftJoin(given, (t, q) => t.Of == q.Name && t.At < q.At && t.Id == 2, (t, q) => new { t.Id, Ratio = q == null ? null : q.Ratio }).Where(static r => r.Ratio != null).ToList().Select(static r => $"{r.Id}:{r.Ratio}")));
}

// A list of each type SQL has values of, short and long enough to be read as a table, and the values of an interpolated text.
static void SqlParameters()
{
    SqlCatalog catalog = new();
    catalog.Add("t", Query.ScanRows((List<int>)[1, 2, 3]));
    Listed<int>("value", 2, static i => i + 10);
    Listed<long>("value", 2, static i => i + 10);
    Listed<short>("value", 2, static _ => 10);
    Listed<uint>("value", 2, static i => (uint)i + 10);
    Listed<decimal>("value * 0.5", 1m, static i => i + 10.25m);
    Listed<double>("value * 0.5e0", 1, static i => i + 10.25);
    Listed<DateOnly>("DATE '2024-01-01' + value", new(2024, 1, 3), static i => new DateOnly(1990, 1, 1).AddDays(i));
    Listed<DateTime>("TIMESTAMP '2024-01-01 00:00:00' + value * INTERVAL 1 HOUR", new(2024, 1, 1, 2, 0, 0), static i => new DateTime(1990, 1, 1).AddDays(i));
    Listed<TimeOnly>("TIME '10:00' + value * INTERVAL 1 HOUR", new(12, 0), static i => new TimeOnly(1, 0).Add(TimeSpan.FromSeconds(i)));
    Listed<Guid>("('00000000-0000-0000-0000-00000000000' || value::VARCHAR)::UUID", new("00000000-0000-0000-0000-000000000002"), static i => new Guid(i + 1, 2, 3, [4, 5, 6, 7, 8, 9, 10, 11]));
    Listed<Half>("value * 0.5e0", (Half)1, static i => (Half)(i % 1000 + 10));
    string[] texts = ["2", .. Enumerable.Range(10, 3000).Select(static i => $"{i}")];
    Same(1L, catalog.Query($"SELECT count(*) FROM (SELECT CAST(value AS VARCHAR) AS v FROM t) WHERE v IN {texts}").ToList<long>()[0]);
    using (var tables = catalog.Query("SHOW TABLES").ToDataReader()) Same((true, "t", "ADDED"), (tables.Read(), tables.GetString(0), tables.GetString(1)));
    // Values read without a type: a list and a map with a NULL in them are of types nothing names.
    using (var nulls = catalog.Query("SELECT [value, NULL], MAP {'a': NULL, 'b': value * 0.5e0}, to_json({'a': [value], 'b': strip_accents('é')}) FROM t WHERE value = 1").ToDataReader())
    {
        Same(true, nulls.Read());
        // (Of boxed values where there is no code for their own types.)
        Same("1, ", string.Join(", ", ((System.Collections.IEnumerable)nulls.GetValue(0)).Cast<object?>()));
        Same((null, 0.5), nulls.GetValue(1) is System.Collections.IDictionary map ? (map["a"], map["b"]) : default((object?, object?)));
        Same("""{"a":[1],"b":"e"}""", nulls.GetString(2));
    }
    Same("Limit 2\n└── Sort by value DESC\n    └── Filter: value IN (1, 3)\n        └── Scan Int32 (memory, ~3 rows): value", string.Join('\n', catalog.Query("EXPLAIN SELECT value FROM t WHERE value IN (1, 3) ORDER BY value DESC LIMIT 2").ToList<string>()));
    Same(1L, catalog.QueryInterpolated($"SELECT count(*) FROM t WHERE value = {3} AND {"a"} = 'a'").ToList<long>()[0]);

    void Listed<T>(string column, T found, Func<int, T> other) where T : struct
    {
        foreach (int many in (int[])[1, 3000])
        {
            T[] values = [found, .. Enumerable.Range(0, many).Select(other)];
            string text = $"SELECT count(*) FROM (SELECT {column} AS v FROM t) WHERE v IN @v";
            Same(1L, catalog.Query(text, ("v", values)).ToList<long>()[0]);
            Same(1L, catalog.Query(text, ("v", (List<T?>)[null, .. values])).ToList<long>()[0]);
        }
    }
}

void Check(string name, Action check)
{
    try
    {
        check();
        Console.WriteLine($"ok {name}");
    }
    catch (Exception e)
    {
        failures++;
        Console.WriteLine($"FAILED {name}: {e}");
    }
}

static T[] InMemory<T>(T[] rows)
{
    using ArrowRowBuilder<T> builder = new();
    builder.AppendRange(rows);
    using ArrowBatchCursor<T> cursor = ArrowRowMapper<T>.CreateCursor(builder.ExportBatch(), ownsBatch: true);
    return [.. Enumerable.Range(0, cursor.Length).Select(cursor.ReadRow)];
}

IEnumerable<T> RoundTrip<T>(string name, T[] rows, Action<string, T[]> write, Func<string, List<T>> read)
{
    string path = Path.Combine(directory, name);
    write(path, rows);
    return read(path);
}

static void Same<T>(T expected, T actual)
{
    if (!EqualityComparer<T>.Default.Equals(expected, actual)) throw new InvalidDataException($"expected {expected}, got {actual}");
}

// Records of plain values: equal as they are.
static void SameRows(Trade[] expected, IEnumerable<Trade> actual)
{
    Trade[] rows = [.. actual];
    if (!expected.SequenceEqual(rows)) throw new InvalidDataException($"expected {string.Join<Trade>(" | ", expected)}, got {string.Join<Trade>(" | ", rows)}");
}

static void Refused(string type, string done, Action action)
{
    try
    {
        action();
    }
    catch (NotSupportedException e) when (e.Message.Contains($"Rows of type {type} cannot be {done}") && e.Message.Contains("[FrameRow]"))
    {
        return;
    }
    throw new InvalidDataException("not refused");
}

static string Text(IEnumerable<Order> orders) => string.Join(" | ", orders.Select(static o =>
    $"{o.Id} {o.Main} [{string.Join(", ", o.Legs)}] [{string.Join(", ", o.Tags)}] [{string.Join(", ", o.Map)}] [{string.Join(", ", o.Counts)}] {o.Side} {o.At.X} {o.At.Y}"));

public enum Side { Buy, Sell }

[FrameRow]
public sealed record Trade(int Id, double Price, decimal Fee, DateTime At, string? Note, bool Open, int? Lots, Side Side);

public sealed record Leg(string Name, double? Ratio);

public struct Place
{
    public int X { get; set; }
    public double Y { get; init; }
}

[FrameRow]
public sealed record Order(int Id, Leg? Main, List<Leg> Legs, string[] Tags, Dictionary<string, int> Map, List<int> Counts, Side? Side, Place At);

[FrameRow]
public sealed class Settable
{
    public int A { get; init; }
    public string? B { get; private set; }
    public required string C { get; init; }

    public static Settable Of(int a, string b, string c) => new() { A = a, B = b, C = c };
}

public sealed record Tagged([property: System.Text.Json.Serialization.JsonPropertyName("text")] string? Text, int Number);

public sealed record Said(int Id, Side Side, Guid Key, decimal Fee, string? Text);

public sealed record Inner(string Name, double? Ratio);

public sealed record Unmarked(int Id, Inner? Main);
