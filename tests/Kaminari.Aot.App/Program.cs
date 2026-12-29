using System.Runtime.CompilerServices;
using Kaminari.Sazanami;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;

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

// Types without the mark: a refusal that names it, whichever way they come.
Check("unmarked rows written", () => Refused("Unmarked", "written", () => new ArrowRowBuilder<Unmarked>().Dispose()));
Check("unmarked rows to CSV", () => Refused("Unmarked", "written", () => CsvWriter.WriteRows(Path.Combine(directory, "u.csv"), [new Unmarked(1, null)])));
Check("unmarked rows to JSON", () => Refused("Unmarked", "written", () => JsonWriter.WriteRows(Path.Combine(directory, "u.json"), [new Unmarked(1, null)])));
Check("unmarked nested rows read", () => Refused("Unmarked", "read", () => ParquetFile.ReadList<Unmarked>(Path.Combine(directory, "o.parquet"))));
return failures;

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

public sealed record Inner(string Name, double? Ratio);

public sealed record Unmarked(int Id, Inner? Main);
