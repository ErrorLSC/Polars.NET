using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Delta;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Delta tables as tables of queries: those other engines wrote, and logs written here for what those do not have.</summary>
public sealed class DeltaScanTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-delta").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private static string Written(string name) => Path.Combine(AppContext.BaseDirectory, "TestData", "delta", name);

    public sealed record Value(int value);

    // ---- tables of other engines

    /// <summary>Rows 0 and 9 are marked as deleted: read, filtered, counted by the log, from either end, and before they were.</summary>
    [Fact]
    public async Task ADeletionVector_LeavesItsRowsOut()
    {
        Query<Value> rows = Query.ScanDelta<Value>(Written("table-with-dv-small"));
        Assert.Equal(Enumerable.Range(1, 8), rows.Select(static r => r.value).ToList());
        Assert.Equal(Enumerable.Range(1, 8), (await rows.ToListAsync()).Select(static r => r.value));
        Assert.Equal(8, rows.Count());
        Assert.Equal([1, 2], rows.Where(static r => r.value < 3).Select(static r => r.value).ToList());
        Assert.Equal((1, 8), (rows.First().value, rows.AsEnumerable().Last().value));
        Assert.Equal([7, 8], rows.Skip(6).Select(static r => r.value).ToList());
        Assert.Equal([7, 8], rows.TakeLast(2).Select(static r => r.value).ToList());
        Assert.Equal([8, 7], rows.Reverse().Take(2).Select(static r => r.value).ToList());
        Assert.Equal(10, Query.ScanDelta<Value>(Written("table-with-dv-small"), new() { Version = 0 }).Count());
    }

    /// <summary>A checkpoint, and a column that is in the log alone.</summary>
    [Fact]
    public void PartitionColumns_HaveTheLogsValues()
    {
        Query rows = Query.ScanDelta(Written("app-txn-checkpoint"));
        Assert.Equal(["id", "value", "modified"], rows.Schema.Select(static c => c.Name));
        using SqlCatalog catalog = new();
        catalog.Add("events", rows);
        Assert.Equal([("2021-02-01", 16L, 4, 11), ("2021-02-02", 6L, 1, 3)],
            catalog.Query("SELECT modified, count(*), min(value), max(value) FROM events GROUP BY modified ORDER BY modified").ToList<(string, long, int, int)>());
        Assert.Equal(6, catalog.Query("SELECT id FROM events WHERE modified = '2021-02-02'").ToList<string>().Count);
    }

    /// <summary>The tables of the Delta Acceptance Tests, each version against the rows Spark read of it. (Not in the repository: see TestData/README.md of Seseragi.Lakehouse.Tests.)</summary>
    [Fact]
    public void AcceptanceTables_GiveSparksRows()
    {
        string cases = Path.Combine(Path.GetDirectoryName(SourceFile())!, "..", "Seseragi.Lakehouse.Tests", "TestData", "dat", "out", "reader_tests", "generated");
        if (!Directory.Exists(cases)) return;
        using SqlCatalog catalog = new() { AllowFileReads = true };
        List<string> wrong = [];
        foreach (string expected in Directory.EnumerateDirectories(cases).SelectMany(static c => Directory.EnumerateDirectories(Path.Combine(c, "expected"))).Order())
        {
            string table = Path.GetFullPath(Path.Combine(expected, "..", "..", "delta")), version = Path.GetFileName(expected);
            string delta = "delta_scan('" + table + "'" + (version[0] == 'v' ? ", version := " + version[1..] : "") + ")", spark = "read_parquet('" + expected + "/table_content/*.parquet')";
            try
            {
                string columns = string.Join(", ", catalog.Query("SELECT * FROM " + spark).Schema.Select(static c => "\"" + c.Name + "\""));
                string differing = "SELECT count(*) FROM ((SELECT " + columns + " FROM " + delta + " EXCEPT ALL SELECT " + columns + " FROM " + spark + ") UNION ALL (SELECT " + columns + " FROM " + spark + " EXCEPT ALL SELECT " + columns + " FROM " + delta + "))";
                if (catalog.Query(differing).ToList<long>() is not [0]) wrong.Add($"{Path.GetFileName(Path.GetDirectoryName(table))} {version}: other rows");
            }
            catch (Exception e)
            {
                wrong.Add($"{Path.GetFileName(Path.GetDirectoryName(table))} {version}: {e.Message}");
            }
        }
        if (wrong.Count > 0) Assert.Fail(string.Join("\n", wrong));

        static string SourceFile([CallerFilePath] string path = "") => path;
    }

    // ---- tables written here

    private string Table(string schema, string partitionedBy = "", string configuration = "", string protocol = """{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["columnMapping","typeWidening","timestampNtz"],"writerFeatures":["columnMapping","typeWidening","timestampNtz"]}""")
    {
        string table = Path.Combine(_directory, "t");
        string escaped = ("""{"type":"struct","fields":[""" + schema + "]}").Replace("\"", "\\\"", StringComparison.Ordinal);
        Commit(table, 0, "{\"protocol\":" + protocol + "}", $$$"""{"metaData":{"id":"t","format":{"provider":"parquet","options":{}},"schemaString":"{{{escaped}}}","partitionColumns":[{{{partitionedBy}}}],"configuration":{ {{{configuration}}} } } }""");
        return table;
    }

    internal static void Commit(string table, int version, params string[] actions)
    {
        Directory.CreateDirectory(Path.Combine(table, "_delta_log"));
        File.WriteAllLines(Path.Combine(table, "_delta_log", $"{version:D20}.json"), actions);
    }

    internal static string Column(string name, string type, string metadata = "") => $$"""{"name":"{{name}}","type":{{(type[0] == '{' ? type : "\"" + type + "\"")}},"nullable":true,"metadata":{ {{metadata}} } }""";

    private static string Mapped(int id, string physical) => $$""" "delta.columnMapping.id":{{id}},"delta.columnMapping.physicalName":"{{physical}}" """;

    /// <summary>A file written, and the action that adds it.</summary>
    internal static string Add<T>(string table, string file, T[] rows, string partitions = "", string? statistics = null)
    {
        rows.AsQuery().WriteParquet(Path.Combine(table, file));
        string stats = (statistics ?? $$"""{"numRecords":{{rows.Length}}}""").Replace("\"", "\\\"", StringComparison.Ordinal);
        return $$$"""{"add":{"path":"{{{file}}}","partitionValues":{ {{{partitions}}} },"size":{{{new FileInfo(Path.Combine(table, file)).Length}}},"modificationTime":0,"dataChange":true,"stats":"{{{stats}}}"}}""";
    }

    private sealed record Id(long id);

    private sealed record Sale(long Id, long? Year, string? Name);

    /// <summary>A file that the log rules out is not opened: it is gone.</summary>
    [Fact]
    public void Files_TheLogRulesOut_AreNotOpened()
    {
        string table = Table(string.Join(",", Column("year", "integer"), Column("id", "long"), Column("name", "string")), "\"year\"");
        Commit(table, 1,
            Add<Id>(table, "a.parquet", [new(1), new(2)], "\"year\":\"2024\"", """{"numRecords":2,"minValues":{"id":1},"maxValues":{"id":2},"nullCount":{"id":0}}"""),
            Add<Id>(table, "b.parquet", [new(30)], "\"year\":\"2025\"", """{"numRecords":1,"minValues":{"id":30},"maxValues":{"id":30},"nullCount":{"id":0}}"""),
            Add<Id>(table, "c.parquet", [new(31)], "\"year\":null", """{"numRecords":1,"minValues":{"id":31},"maxValues":{"id":31},"nullCount":{"id":0}}"""));
        Query<Sale> sales = Query.ScanDelta<Sale>(table);
        Assert.Equal([new(1, 2024, null), new(2, 2024, null), new(30, 2025, null), new(31, null, null)], sales.ToList());
        Assert.Equal([31L], sales.Where(static s => s.Year == null).Select(static s => s.Id).ToList());

        File.Delete(Path.Combine(table, "a.parquet"));
        Assert.Equal([30L], sales.Where(static s => s.Year > 2024).Select(static s => s.Id).ToList());
        Assert.Equal([30L, 31L], sales.Where(static s => s.Id >= 30).Select(static s => s.Id).ToList());
        Assert.ThrowsAny<IOException>(() => sales.ToList());
    }

    public sealed record InFile(long b, string a, Nested n);

    public sealed record Nested(int y, int x);

    public sealed record InTable(long a, string b, Turned m);

    public sealed record Turned(int x, int y);

    /// <summary>
    /// Names changed round, within a struct too; the files' statistics go by their own names, and whole rows and single fields by the table's. What ids the files have says nothing
    /// where the table maps by names, and is all that counts where it maps by ids.
    /// </summary>
    [Theory]
    [InlineData("name")]
    [InlineData("id")]
    public void MappedColumns_AreFoundByTheirPhysicalNamesOrIds(string mode)
    {
        string nested = """{"type":"struct","fields":[""" + Column("x", "integer", Mapped(4, "y")) + "," + Column("y", "integer", Mapped(5, "x")) + "]}";
        string table = Table(string.Join(",", Column("a", "long", Mapped(1, "b")), Column("b", "string", Mapped(2, "a")), Column("m", nested, Mapped(3, "n"))), configuration: "\"delta.columnMapping.mode\":\"" + mode + "\"");
        string add = Add<InFile>(table, "a.parquet", [new(1, "one", new(10, 11)), new(2, "two", new(20, 21))], statistics: """{"numRecords":2,"minValues":{"b":1},"maxValues":{"b":2},"nullCount":{"b":0}}""");
        // The ids of the struct's fields: the table's, or changed round.
        int first = mode == "id" ? 4 : 5;
        string path = Path.Combine(table, "a.parquet");
        using (ParquetFile written = ParquetFile.Open(path))
        {
            using ParquetReader reader = written.OpenReader();
            RecordBatch[] batches = [.. reader.ReadBatches()];
            Field[] own = [.. written.Schema.FieldsList];
            StructType nestedOwn = (StructType)own[2].DataType;
            StructType ids = new([ArrowFieldIds.With(nestedOwn.Fields[0], first), ArrowFieldIds.With(nestedOwn.Fields[1], 9 - first)]);
            Schema schema = new([ArrowFieldIds.With(own[0], 1), ArrowFieldIds.With(own[1], 2), ArrowFieldIds.With(new Field("n", ids, true), 3)], null);
            ParquetWriter.Write(path + ".new", schema, batches);
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
        File.Move(path + ".new", path, overwrite: true);
        Commit(table, 1, add.Replace("\"size\":", "\"size\":" + new FileInfo(path).Length + ",\"was\":", StringComparison.Ordinal));
        Query<InTable> rows = Query.ScanDelta<InTable>(table);
        Assert.Equal([new(1, "one", new(10, 11)), new(2, "two", new(20, 21))], rows.ToList());
        Assert.Equal([21], rows.Where(static r => r.a == 2 && r.m.x == 20).Select(static r => r.m.y).ToList());
        Assert.Empty(rows.Where(static r => r.b == "1").ToList());
    }

    public sealed record Narrow(int n, DateOnly d);

    /// <summary>A file from before its columns were widened and one was added.</summary>
    [Fact]
    public void AnOlderFile_IsReadInTheTablesTypes()
    {
        static string Changed(string from, string to) => $$""" "delta.typeChanges":[{"fromType":"{{from}}","toType":"{{to}}"}] """;
        string table = Table(string.Join(",", Column("n", "long", Changed("integer", "long")), Column("d", "timestamp_ntz", Changed("date", "timestamp_ntz")), Column("more", "double")), configuration: "\"delta.enableTypeWidening\":\"true\"");
        Commit(table, 1, Add<Narrow>(table, "a.parquet", [new(7, new(2024, 5, 6))]));
        Assert.Equal([(7L, new DateTime(2024, 5, 6), (double?)null)], Query.ScanDelta(table).ToList<(long, DateTime, double?)>());
    }

    /// <summary>Each run reads the newest version, without reading the log again where there is none newer; a version or a time that is named stays.</summary>
    [Fact]
    public async Task ARun_ReadsTheNewestVersion()
    {
        string table = Table(Column("id", "long"));
        Query all = Query.ScanDelta(table);
        Assert.Empty(all.ToList<long>());
        Commit(table, 1, Add<Id>(table, "a.parquet", [new(1)]));
        Query first = Query.ScanDelta(table, new() { Version = 1 });
        Query<Id> then = await Query.ScanDeltaAsync<Id>(table, new() { AsOf = DateTimeOffset.UtcNow });
        using SqlCatalog catalog = new() { AllowFileReads = true };
        catalog.Add("items", all);
        Query sum = catalog.Query("SELECT sum(id) FROM items"), named = catalog.Query("SELECT i.id, t.id FROM delta_scan(@at) i LEFT JOIN delta_scan(@at, version := 1) t USING (id) ORDER BY 1".Replace("@at", "'" + table + "'"));
        Assert.Equal([1L], await all.ToListAsync<long>());
        Assert.Equal([(1L, (long?)1L)], named.ToList<(long, long?)>());

        await Task.Delay(5); // (a commit's time is counted in milliseconds)
        DateTimeOffset between = DateTimeOffset.UtcNow;
        await Task.Delay(5);
        Commit(table, 2, Add<Id>(table, "b.parquet", [new(20)]), """{"commitInfo":{}}""");
        Assert.Equal([1L, 20L], all.ToList<long>());
        Assert.Equal([21m], sum.ToList<decimal>());
        Assert.Equal([(1L, 1L), (20L, null)], named.ToList<(long, long?)>());
        Assert.Equal([1L], first.ToList<long>());
        Assert.Equal([1L], then.Select(static i => i.id).ToList());
        Assert.Equal([1L], Query.ScanDelta(table, new() { AsOf = between }).ToList<long>());

        File.WriteAllText(Path.Combine(table, "_delta_log", $"{1:D20}.json"), "not a commit");
        Assert.Equal([1L, 20L], all.ToList<long>());
        Assert.Throws<DeltaException>(() => Query.ScanDelta(table));
    }

    [Fact]
    public void WhatIsNotRead_IsNamed()
    {
        Assert.Contains($"no Delta table at '{_directory}'", Assert.Throws<DeltaTableNotFoundException>(() => Query.ScanDelta(_directory)).Message);
        Assert.Contains("object stores", Assert.Throws<NotSupportedException>(() => Query.ScanDelta("s3://lake/t")).Message);
        string table = Table(Column("id", "long") + "," + Column("v", "variant"));
        Assert.Contains("'v'", Assert.Throws<NotSupportedException>(() => Query.ScanDelta(table)).Message);
        Assert.Throws<ArgumentException>(() => Query.ScanDelta(table, new() { Version = 1, AsOf = DateTimeOffset.UtcNow }));
        Assert.Contains("'Nothing'", Assert.Throws<ArgumentException>(() => Query.ScanDelta<Lacking>(Written("table-with-dv-small"))).Message);
        Assert.Contains("latest version is 1", Assert.Throws<DeltaException>(() => Query.ScanDelta(Written("table-with-dv-small"), new() { Version = 7 })).Message);
        using SqlCatalog catalog = new() { AllowFileReads = true };
        foreach (var (options, reason) in ((string, string)[])[("versions := 1", "no option of reading a Delta table"), ("version := 1, as_of := '2024-01-01'", "does not go with version"), ("as_of := 'noon'", "is a time")])
            Assert.Contains(reason, Assert.Throws<SqlException>(() => catalog.Query("SELECT * FROM delta_scan('t', " + options + ")")).Message);
    }

    private sealed record Lacking(int Nothing);
}
