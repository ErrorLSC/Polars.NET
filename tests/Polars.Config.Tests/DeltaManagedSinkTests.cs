using System.Runtime.CompilerServices;
using System.Text.Json;
using Kaminari.Seseragi.Files.Parquet;
using Polars.CSharp;
using Polars.NET.Core;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Storage;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Arrow.TypeSystem;
using static Polars.CSharp.Polars;
using ArrowField = Apache.Arrow.Field;
using ArrowTypes = Apache.Arrow.Types;
using TableFiles = Kaminari.Seseragi.Lakehouse.Delta.DataFiles;
using DeltaSchema = Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Polars.Config.Tests;

/// <summary>
/// Delta data files written by the managed Parquet writer (<see cref="ManagedSink"/>; here, in the serial project, for
/// its process-wide memory budget and footer counts): the rows come back, the log's statistics and the files' Parquet
/// schemas are the ones recorded in <c>Golden/ManagedSink</c> (captured when the writer still ran against the engine's
/// own sink and wrote what it wrote; the root's name and the legacy converted type of UTC timestamps aside). Files
/// split by size on disk and by rows; a failure on the way leaves no file and no commit. Partitioned writes (partition
/// values of every type, Hive-escaped directories, an empty string as null), partitioned change data and clustering's
/// buckets alike; rows grouped by their keys already; files closed early to hold the memory budget, also on a store
/// that holds whole files (the native object store); a failure with many files open leaves none.
/// </summary>
public sealed class DeltaManagedSinkTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"managed_sink_{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_dir)) Directory.Delete(_dir, true);
    }

    private string Table(string name) => Path.Combine(_dir, name);

    /// <summary>
    /// Checks lines against the golden file <paramref name="name"/> (under <c>Golden/ManagedSink</c> next to this
    /// source); with <c>POLARS_NET_UPDATE_GOLDEN=1</c> writes them instead.
    /// </summary>
    private static void Golden(string name, IEnumerable<string> lines, [CallerFilePath] string source = "")
    {
        string path = Path.Combine(Path.GetDirectoryName(source)!, "Golden", "ManagedSink", name + ".txt");
        string[] actual = [.. lines];
        if (Environment.GetEnvironmentVariable("POLARS_NET_UPDATE_GOLDEN") == "1")
        {
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            File.WriteAllLines(path, actual);
            return;
        }
        Assert.True(File.Exists(path), $"no golden file {path}");
        Assert.Equal(File.ReadAllLines(path), actual);
    }

    private static long Records(JsonElement add) => JsonDocument.Parse(add.GetProperty("stats").GetString()!).RootElement.GetProperty("numRecords").GetInt64();

    private static string[] DataFiles(string table, string under = "") =>
        [.. Directory.GetFiles(Path.Combine(table, under), "*.parquet", SearchOption.AllDirectories)
            .Where(f => !f.Contains("_delta_log") && (under.Length > 0 || !f.Contains("_change_data"))).Order()];

    private static string[] AllFiles(string table) => [.. Directory.GetFiles(table, "*", SearchOption.AllDirectories).Order()];

    /// <summary>The adds of every commit, in commit order.</summary>
    private static List<JsonElement> Adds(string table)
    {
        List<JsonElement> adds = [];
        foreach (string commit in Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json").Order())
        {
            foreach (string line in File.ReadLines(commit))
            {
                using JsonDocument action = JsonDocument.Parse(line);
                if (action.RootElement.TryGetProperty("add", out JsonElement add)) adds.Add(add.Clone());
            }
        }
        return adds;
    }

    /// <summary>The schema elements of a data file, one line each, the known differences taken out.</summary>
    private static string[] SchemaOf(string file, bool names = true)
    {
        using ParquetFile parquet = ParquetFile.Open(file);
        return [.. parquet.Metadata.Thrift!.Schema.Skip(1).Select(e =>
            $"{(names ? Stable(e.Name) : "")} {e.Type?.ToString() ?? "group"} {e.Repetition} children={e.NumChildren} logical={e.LogicalType?.Kind} " +
            $"converted={(e.ConvertedType is Kaminari.Seseragi.Files.Parquet.Metadata.ConvertedType.TimestampMicros or Kaminari.Seseragi.Files.Parquet.Metadata.ConvertedType.TimestampMillis ? null : e.ConvertedType)} " +
            $"id={e.FieldId} len={e.TypeLength} p={e.Precision} s={e.Scale}")];
    }

    /// <summary>A column name with the random part of the materialized row tracking columns' names cut (each table draws its own).</summary>
    private static string Stable(string name) =>
        name.StartsWith("_row-id-col-", StringComparison.Ordinal) ? "_row-id-col-*"
        : name.StartsWith("_row-commit-version-col-", StringComparison.Ordinal) ? "_row-commit-version-col-*"
        : name;

    private static string AddedFile(string table, JsonElement add) => Path.Combine(table, Uri.UnescapeDataString(add.GetProperty("path").GetString()!));

    private static string CreatedBy(string file)
    {
        using ParquetFile parquet = ParquetFile.Open(file);
        return parquet.Metadata.Thrift!.CreatedBy ?? "";
    }

    private static DataFrame Typed(int rows)
    {
        using DataFrame typed = DataFrame.From<Row>([.. Enumerable.Range(0, rows).Select(Row.Of)]);
        return typed.Lazy().WithColumns(
            Col("Money").Cast(DataType.Decimal(9, 2)).Alias("D9"),
            Col("Money").Cast(DataType.Decimal(18, 4)).Alias("D18"),
            Col("At").Cast(DataType.Datetime(TimeUnit.Microseconds)).Alias("Ntz"),
            When(Col("Id") == 7).Then(double.NaN).Otherwise(Col("Double")).Alias("WithNaN")).Collect();
    }

    /// <summary>
    /// A write whose statistics (each file's, in the log's order) and file schemas are the recorded ones; the rows come
    /// back as <paramref name="expected"/>.
    /// </summary>
    private void AsRecorded(string golden, string table, DataFrame expected, string orderBy = "Id")
    {
        using (DataFrame read = DataFrame.ReadDelta(table).Sort(orderBy))
            Assert.True(read.Equals(expected), "the table holds other rows");
        List<JsonElement> adds = Adds(table);
        Golden(golden + ".stats", adds.Select(a => a.GetProperty("stats").GetString()!));
        // File by file, in the log's order (their names are random).
        Golden(golden + ".schema", adds.SelectMany((a, i) => (string[])[$"# file {i}", .. SchemaOf(AddedFile(table, a))]));
        Assert.All(DataFiles(table), f => Assert.StartsWith("seseragi", CreatedBy(f)));
    }

    [Fact]
    public void EveryType_WritesWhatTheEnginesSinkWrote()
    {
        using DataFrame rows = Typed(3000);
        rows.WriteDelta(Table("managed"));
        AsRecorded("every_type", Table("managed"), rows);

        // The files' own bounds are whole (the table's statistics cut strings their own way): a reader pruning row
        // groups on them sees the real 80-character maximum.
        using ParquetFile file = ParquetFile.Open(DataFiles(Table("managed"))[0]);
        int text = System.Array.FindIndex(file.Metadata.Thrift!.RowGroups[0].Columns, c => c.MetaData!.PathInSchema.SequenceEqual(["Text"]));
        var statistics = file.Metadata.Thrift.RowGroups[0].Columns[text].MetaData!.Statistics!;
        Assert.True(statistics.MaxValue!.Length > 64);
        Assert.True(statistics.IsMaxValueExact);
    }

    [Fact]
    public void ColumnMapping_FieldIdsAreTheTables_AtAnyDepth()
    {
        using DataFrame rows = Typed(500);
        using PolarsSchema schema = rows.Schema;
        string table = Table("mapped");
        Delta.CreateTable(table, schema, properties: new() { ["delta.columnMapping.mode"] = "id" });
        rows.WriteDelta(table, mode: DeltaSaveMode.Append);

        // The ids of the log's schema by physical name (struct fields inside too), against the file's.
        using JsonDocument metadata = JsonDocument.Parse(File.ReadLines(Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json").Order().First())
            .First(l => l.Contains("\"metaData\"")));
        Dictionary<string, int> ids = [];
        void Collect(JsonElement fields)
        {
            foreach (JsonElement field in fields.EnumerateArray())
            {
                JsonElement meta = field.GetProperty("metadata");
                ids[meta.GetProperty("delta.columnMapping.physicalName").GetString()!] = meta.GetProperty("delta.columnMapping.id").GetInt32();
                if (field.GetProperty("type") is { ValueKind: JsonValueKind.Object } type && type.GetProperty("type").GetString() == "struct")
                    Collect(type.GetProperty("fields"));
            }
        }
        using (JsonDocument tableSchema = JsonDocument.Parse(metadata.RootElement.GetProperty("metaData").GetProperty("schemaString").GetString()!))
            Collect(tableSchema.RootElement.GetProperty("fields"));

        using ParquetFile file = ParquetFile.Open(DataFiles(table)[0]);
        var named = file.Metadata.Thrift!.Schema.Where(e => e.Name.StartsWith("col-", StringComparison.Ordinal)).ToList();
        Assert.Equal(ids.Count, named.Count);
        Assert.All(named, e => Assert.Equal(ids[e.Name], e.FieldId));
        using DataFrame read = DataFrame.ReadDelta(table).Sort("Id");
        Assert.True(read.Equals(rows), "the table holds other rows");
    }

    [Fact]
    public void RowTrackingAndChangeData_OfAnUpdate_AreWhatTheEnginesSinkWrote()
    {
        using DataFrame rows = Typed(2000);
        Dictionary<string, string> properties = new() { [DeltaTableProperties.EnableRowTracking] = "true", [DeltaTableProperties.EnableChangeDataFeed] = "true" };
        string table = Table("managed");
        using (PolarsSchema schema = rows.Schema) Delta.CreateTable(table, schema, properties: properties);
        rows.WriteDelta(table, mode: DeltaSaveMode.Append);
        using DataFrame idsBefore = LazyFrame.ScanDelta(table, rowIdColumn: "row_id").Select(Col("Id"), Col("row_id")).Collect().Sort("Id");
        Delta.Update(table, Col("Id") < 300, new Dictionary<string, Expr> { ["Int"] = Col("Int") + 1 });
        using DataFrame updated = rows.Lazy().WithColumns(When(Col("Id") < 300).Then(Col("Int") + 1).Otherwise(Col("Int")).Alias("Int")).Collect();
        AsRecorded("row_tracking_update", table, updated);

        // The change data: the pre- and post-images of the 300 rows updated.
        using DataFrame read = DataFrame.ReadParquet(Path.Combine(table, "_change_data", "*.parquet"));
        using DataFrame changes = read.Sort([(IntoSelector)"Id", "_change_type"]);
        Assert.Equal(600, changes.Height);
        using DataFrame pre = changes.Filter(Col("_change_type") == "update_preimage").Select(Col("Id"), Col("Int")).Sort("Id");
        using DataFrame post = changes.Filter(Col("_change_type") == "update_postimage").Select(Col("Id"), Col("Int")).Sort("Id");
        using DataFrame original = rows.Filter(Col("Id") < 300).Select(Col("Id"), Col("Int")).Sort("Id");
        Assert.True(pre.Equals(original), "the pre-images");
        using DataFrame raised = original.Lazy().WithColumns((Col("Int") + 1).Alias("Int")).Collect();
        Assert.True(post.Equals(raised), "the post-images");
        // The rewritten file carries the materialized row ids: the same ids come back.
        using DataFrame idsAfter = LazyFrame.ScanDelta(table, rowIdColumn: "row_id").Select(Col("Id"), Col("row_id")).Collect().Sort("Id");
        Assert.True(idsBefore.Equals(idsAfter), "the row ids differ");
    }

    [Fact]
    public void Files_SplitBySizeOnDisk_AndByRows()
    {
        using DataFrame rows = Typed(200_000);
        const long Target = 1 << 20;
        string bySize = Table("by_size");
        // Pages small against the files: a file's size is known to within its open pages (taken at their plain size).
        rows.WriteDelta(bySize, approxBytesPerFile: Target, dataPageSize: 32 << 10);
        long[] sizes = [.. DataFiles(bySize).Select(f => new FileInfo(f).Length)];
        Assert.True(sizes.Length >= 10, $"{sizes.Length} files");
        Assert.All(Adds(bySize).Select(a => a.GetProperty("size").GetInt64()).SkipLast(1), size => Assert.InRange(size, Target * 85 / 100, Target * 115 / 100));
        Assert.Equal(sizes.Order(), Adds(bySize).Select(a => a.GetProperty("size").GetInt64()).Order());

        string byRows = Table("by_rows");
        rows.WriteDelta(byRows, maxRowsPerFile: 30_000);
        long[] counts = [.. Adds(byRows).Select(a => JsonDocument.Parse(a.GetProperty("stats").GetString()!).RootElement.GetProperty("numRecords").GetInt64())];
        Assert.Equal(200_000, counts.Sum());
        Assert.All(counts, c => Assert.InRange(c, 1, 30_000));
        Assert.Equal(6, counts.Count(c => c == 30_000));

        using DataFrame read = DataFrame.ReadDelta(bySize).Sort("Id");
        Assert.True(read.Equals(rows), "the table holds other rows");
    }

    [Fact]
    public void TheFilesFooters_AreFreed_OnceRead_OrWhenTheWriteFails()
    {
        // The managed sink hands its files' footers (native bytes) to the commit, which reads their statistics and
        // frees them; a failed write frees those of the files it closed.
        using DataFrame rows = Typed(100_000);
        long live = ParquetFooter.Held;
        rows.WriteDelta(Table("footers"), maxRowsPerFile: 10_000);
        Assert.Equal(10, DataFiles(Table("footers")).Length);
        Assert.Equal(live, ParquetFooter.Held);

        // A cast failing on a late batch: files of the earlier ones are closed by then.
        using DataFrame more = Typed(300_000);
        LazyFrame failing = more.Lazy().WithColumns(When(Col("Id") == 250_000).Then(Lit(1000)).Otherwise(Col("Tiny")).Cast(DataType.Int8, strict: true).Alias("Tiny"));
        Assert.ThrowsAny<Exception>(() => failing.SinkDelta(Table("failing"), maxRowsPerFile: 10_000));
        Assert.Equal(live, ParquetFooter.Held);
    }

    [Fact]
    public void DatasetFilesFooters_AreFreed_CompletedOrAborted()
    {
        var schema = new Apache.Arrow.Schema([new ArrowField("id", ArrowTypes.Int64Type.Default, true)], null);
        void Write(string name, bool complete)
        {
            using ParquetDatasetWriter writer = ParquetDatasetWriter.Create(Table(name), schema, dataset: new() { MaxRowsPerFile = 10 });
            using (var batch = new Apache.Arrow.RecordBatch(schema, [new Apache.Arrow.Int64Array.Builder().AppendRange(Enumerable.Range(0, 50).Select(i => (long)i)).Build()], 50))
                writer.Write(batch);
            if (complete) Assert.Equal(5, writer.Complete().Files.Count);
            else writer.Abort(); // five files closed at their row limit: their footers held by the sink
        }
        long live = ParquetFooter.Held;
        Write("completed", complete: true);
        Assert.Equal(live, ParquetFooter.Held);
        Write("aborted", complete: false);
        Assert.Equal(live, ParquetFooter.Held);
    }

    [Fact]
    public void AFailureOnTheWay_LeavesNoFileAndNoCommit()
    {
        // A cast that fails on a row of the second batch: the first file is open (or written) by then.
        using DataFrame rows = Typed(300_000);
        string table = Table("failed");
        using (DataFrame first = Typed(10)) first.WriteDelta(table);
        string[] before = AllFiles(table);
        LazyFrame failing = rows.Lazy().WithColumns(When(Col("Id") == 250_000).Then(Lit(1000)).Otherwise(Col("Tiny")).Cast(DataType.Int8, strict: true).Alias("Tiny"));
        Assert.ThrowsAny<Exception>(() => failing.SinkDelta(table, mode: DeltaSaveMode.Append));
        Assert.Equal(before, AllFiles(table)); // no data file, no temporary file, no commit
        Assert.Single(Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json"));
    }

    [Fact]
    public void TheCodecAndRowGroups_AreTheOnesAskedFor()
    {
        using DataFrame rows = Typed(3000);
        string table = Table("zstd");
        rows.WriteDelta(table, compression: ParquetCompression.ZSTD, rowGroupSize: 1000);
        string file = Assert.Single(DataFiles(table));
        Assert.EndsWith(".zstd.parquet", file);
        using ParquetFile parquet = ParquetFile.Open(file);
        var groups = parquet.Metadata.Thrift!.RowGroups;
        Assert.Equal(3, groups.Length);
        Assert.All(groups.SelectMany(g => g.Columns), c => Assert.Equal(Kaminari.Seseragi.Files.Parquet.Metadata.CompressionCodec.Zstd, c.MetaData!.Codec));
    }

    private static DataFrame WithPartitionColumns(int rows)
    {
        string?[] strings = [" a b ", "x=y/z", "50%", "日本語", "", null, "plain", "a:b#c"];
        // Floating keys: -0.0 is 0.0 and every NaN one value (the IR's grouping keys).
        double?[] floats = [0.0, -0.0, double.NaN, BitConverter.Int64BitsToDouble(0x7FF8000000000001L), 1.5, null];
        using DataFrame keyed = DataFrame.From<Keys>([.. Enumerable.Range(0, rows).Select(i => new Keys(
            i, strings[i % strings.Length], i % 7 - 3, (i % 5) * 10_000_000_000L, DateOnly.FromDayNumber(738_000 + i % 4),
            new DateTime(2024, 1, 1 + i % 3, i % 2, 30, 15, DateTimeKind.Utc), i % 3 == 0, i % 4 * 1.25m, $"value {i}", floats[i % floats.Length]))]);
        return keyed.Lazy().WithColumns(
            Col("PDec").Cast(DataType.Decimal(10, 2)),
            Col("PStr").Cast(DataType.Categorical()).Alias("PCat"),
            Col("PTs").Cast(DataType.Datetime(TimeUnit.Microseconds))).Collect();
    }

    /// <summary>The adds of a table by their partition values (as JSON with sorted keys), each partition's sorted by statistics.</summary>
    private static Dictionary<string, List<JsonElement>> ByPartition(string table) =>
        Adds(table)
            .GroupBy(a => string.Join(",", a.GetProperty("partitionValues").EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal)
                .Select(p => $"{p.Name}={(p.Value.ValueKind == JsonValueKind.Null ? "<null>" : p.Value.GetString())}")))
            .ToDictionary(g => g.Key, g => g.OrderBy(a => a.GetProperty("stats").GetString(), StringComparer.Ordinal).ToList());

    /// <summary>
    /// The rows as a table partitioned by <paramref name="partitions"/> reads them: the categorical column as text, an
    /// empty string partition value as null (Spark writes it so).
    /// </summary>
    private static DataFrame AsRead(DataFrame rows, IEnumerable<string> partitions)
    {
        LazyFrame lazy = rows.Lazy().WithColumns(Col("PCat").Cast(DataType.String));
        foreach (string p in partitions.Where(p => p is "PStr" or "PCat"))
            lazy = lazy.WithColumns(When(Col(p) == "").Then(Lit((string?)null)).Otherwise(Col(p)).Alias(p));
        return lazy.Collect();
    }

    /// <summary>
    /// A partitioned write as recorded: the rows come back as <paramref name="expected"/>, and per partition (by its
    /// values) the directories, the rows and each file's statistics are the recorded ones, with the schema of one file.
    /// </summary>
    private void PartitionedAsRecorded(string golden, string table, DataFrame expected)
    {
        using (DataFrame read = DataFrame.ReadDelta(table).Sort("Id"))
            Assert.True(read.Equals(expected), "the table holds other rows");
        static string? DirectoryOf(JsonElement add) => Path.GetDirectoryName(add.GetProperty("path").GetString());
        Dictionary<string, List<JsonElement>> adds = ByPartition(table);
        Golden(golden + ".partitions", adds.OrderBy(p => p.Key, StringComparer.Ordinal).SelectMany(p => (string[])
        [
            $"# {p.Key} | {string.Join(",", p.Value.Select(DirectoryOf).Distinct().Order(StringComparer.Ordinal))} | {p.Value.Sum(Records)} rows",
            .. p.Value.Select(a => a.GetProperty("stats").GetString()!),
        ]));
        Golden(golden + ".schema", SchemaOf(AddedFile(table, Adds(table)[0])));
        Assert.All(DataFiles(table), f => Assert.StartsWith("seseragi", CreatedBy(f)));
    }

    [Theory]
    [InlineData("PStr")]
    [InlineData("PInt,PBool")]
    [InlineData("PLong,PStr")]
    [InlineData("PDate")]
    [InlineData("PTs")]
    [InlineData("PDec")]
    [InlineData("PFloat")]
    [InlineData("PCat")]
    [InlineData("PCat,PInt")]
    public void PartitionedWrites_WriteWhatTheEnginesSinkWrote(string partitionBy)
    {
        using DataFrame rows = WithPartitionColumns(5000);
        string name = partitionBy.Replace(',', '_');
        string table = Table($"managed_{name}");
        rows.WriteDelta(table, partitionBy: Selectors.ByName(partitionBy.Split(',')));
        using DataFrame expected = AsRead(rows, partitionBy.Split(','));
        PartitionedAsRecorded($"partitioned_{name}", table, expected);
    }

    [Fact]
    public void FloatKeys_ZeroAndNaN_AreOnePartitionEach_AmongOtherKeys()
    {
        // The IR's grouping keys: -0.0 is 0.0 and every NaN one value, with other key columns too (the engine's own
        // sink keeps -0.0 and 0.0 apart when it groups by several columns).
        using DataFrame rows = WithPartitionColumns(4200);
        string table = Table("float_keys");
        rows.WriteDelta(table, partitionBy: Selectors.ByName("PFloat", "PInt"));
        List<(string? Float, string Int, long Rows)> partitions = [.. Adds(table).Select(a => (
            a.GetProperty("partitionValues").GetProperty("PFloat").GetString(),
            a.GetProperty("partitionValues").GetProperty("PInt").GetString()!,
            JsonDocument.Parse(a.GetProperty("stats").GetString()!).RootElement.GetProperty("numRecords").GetInt64()))];
        foreach (string pInt in partitions.Select(p => p.Int).Distinct())
        {
            // Of every 42 rows, PInt = i % 7 - 3 and PFloat = floats[i % 6]: per PInt value 200 zeros (0.0, -0.0),
            // 200 NaNs (two payloads) and 100 nulls.
            var zeros = partitions.Where(p => p.Int == pInt && p.Float is "0.0" or "-0.0").ToList();
            Assert.Single(zeros);
            Assert.Equal(200, zeros[0].Rows);
            var nans = partitions.Where(p => p.Int == pInt && p.Float == "NaN").ToList();
            Assert.Single(nans);
            Assert.Equal(200, nans[0].Rows);
            Assert.Equal(100, Assert.Single(partitions, p => p.Int == pInt && p.Float is null).Rows);
        }
    }

    [Fact]
    public void NonFinitePartitionValues_AreWrittenAsSparkWritesThem()
    {
        const string sink = "managed";
        // NaN and the infinities have no JSON number: their partition values are Java's Double.toString, as Spark's.
        double otherNaN = BitConverter.Int64BitsToDouble(0x7FF8000000000001L);
        double?[] doubles = [double.NaN, double.PositiveInfinity, double.NegativeInfinity, 1.5, null, otherNaN];
        using DataFrame rows = DataFrame.From<NonFinite>([.. Enumerable.Range(0, 60).Select(i => new NonFinite(i, doubles[i % 6], (float?)doubles[i % 6]))]);
        foreach (string column in (string[])["D", "F"])
        {
            string table = Table($"non_finite_{sink}_{column}");
            rows.WriteDelta(table, partitionBy: column);
            List<string?> values = [.. Adds(table).Select(a => a.GetProperty("partitionValues").GetProperty(column).GetString()).Distinct().OrderBy(v => v, StringComparer.Ordinal)];
            Assert.Equal([null, "-Infinity", "1.5", "Infinity", "NaN"], values);
            Assert.True(Directory.Exists(Path.Combine(table, $"{column}=NaN")) && Directory.Exists(Path.Combine(table, $"{column}=-Infinity")), "the directories");
            // Read back as written: the NaNs and infinities are values again, the nulls null.
            using DataFrame read = DataFrame.ReadDelta(table).Sort("Id");
            using Apache.Arrow.RecordBatch batch = Polars.NET.Core.Arrow.ArrowFfiBridge.ExportDataFrame(Handle(read));
            Apache.Arrow.IArrowArray got = batch.Column(batch.Schema.GetFieldIndex(column));
            for (int i = 0; i < 60; i++)
            {
                double? expected = doubles[i % 6];
                double? actual = got.IsNull(i) ? null : got is Apache.Arrow.DoubleArray d ? d.GetValue(i) : ((Apache.Arrow.FloatArray)got).GetValue(i);
                Assert.True(expected is null ? actual is null : actual is double a && (double.IsNaN(expected.Value) ? double.IsNaN(a) : a == expected.Value),
                    $"{sink} {column} row {i}: {actual} for {expected}");
            }
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_Handle")]
    private static extern DataFrameHandle Handle(DataFrame df);

    [Fact]
    public void AnEmptyStringPartition_IsTheNullOne_OneFile()
    {
        // Rows of "" and of null, sorted apart, make one partition: one directory, one file.
        using DataFrame rows = WithPartitionColumns(800);
        string table = Table("empty_is_null");
        rows.WriteDelta(table, partitionBy: "PStr");
        string[] nulls = [.. Adds(table).Where(a => a.GetProperty("partitionValues").GetProperty("PStr").ValueKind == JsonValueKind.Null)
            .Select(a => a.GetProperty("path").GetString()!)];
        string file = Assert.Single(nulls);
        Assert.StartsWith("PStr=__HIVE_DEFAULT_PARTITION__/", file);
        Assert.Equal(200, JsonDocument.Parse(Adds(table).Single(a => a.GetProperty("path").GetString() == file).GetProperty("stats").GetString()!)
            .RootElement.GetProperty("numRecords").GetInt64());
    }

    [Fact]
    public void PartitionedChangeData_IsWhatTheEnginesSinkWrote()
    {
        using DataFrame rows = WithPartitionColumns(3000);
        Dictionary<string, string> properties = new() { [DeltaTableProperties.EnableChangeDataFeed] = "true" };
        string table = Table("cdc_managed");
        using (PolarsSchema schema = rows.Schema) Delta.CreateTable(table, schema, partitionBy: ["PStr"], properties: properties);
        rows.WriteDelta(table, mode: DeltaSaveMode.Append);
        Delta.Update(table, Col("Id") % 3 == 0, new Dictionary<string, Expr> { ["PInt"] = Col("PInt") + 100 });
        using DataFrame raisedRows = rows.Lazy().WithColumns(When(Col("Id") % 3 == 0).Then(Col("PInt") + 100).Otherwise(Col("PInt")).Alias("PInt")).Collect();
        using DataFrame updated = AsRead(raisedRows, ["PStr"]);
        PartitionedAsRecorded("partitioned_change_data", table, updated);
        // The change data: under _change_data, in the partitions' directories, the pre- and post-images of the rows updated.
        Golden("partitioned_change_data.directories",
            Directory.GetFiles(Path.Combine(table, "_change_data"), "*.parquet", SearchOption.AllDirectories)
                .Select(f => Path.GetRelativePath(table, Path.GetDirectoryName(f)!)).Distinct().Order(StringComparer.Ordinal));
        using DataFrame read = DataFrame.ReadParquet(Path.Combine(table, "_change_data", "**", "*.parquet"));
        Assert.Equal(2000, read.Height);
        using DataFrame pre = read.Filter(Col("_change_type") == "update_preimage").Select(Col("Id"), Col("PInt")).Sort("Id");
        using DataFrame post = read.Filter(Col("_change_type") == "update_postimage").Select(Col("Id"), Col("PInt")).Sort("Id");
        using DataFrame original = rows.Filter(Col("Id") % 3 == 0).Select(Col("Id"), Col("PInt")).Sort("Id");
        Assert.True(pre.Equals(original), "the pre-images");
        using DataFrame raised = original.Lazy().WithColumns((Col("PInt") + 100).Alias("PInt")).Collect();
        Assert.True(post.Equals(raised), "the post-images");
    }

    [Fact]
    public void ClusteringBuckets_SplitTheFiles_AsTheEnginesSinkDid()
    {
        using DataFrame rows = WithPartitionColumns(20_000);
        string table = Table("clustered_managed");
        using (PolarsSchema schema = rows.Schema) Delta.CreateTable(table, schema, clusterBy: ["PLong", "PInt"]);
        for (int k = 0; k < 4; k++)
        {
            using DataFrame part = rows.Slice(k * 5000, 5000);
            part.WriteDelta(table, mode: DeltaSaveMode.Append);
        }
        Assert.True(Delta.Optimize(table, targetSizeMb: 1) > 0);
        using (DataFrame read = DataFrame.ReadDelta(table).Sort("Id"), expected = rows.Lazy().WithColumns(Col("PCat").Cast(DataType.String)).Collect())
            Assert.True(read.Equals(expected), "the table holds other rows");
        // The optimize's files: as many as recorded, each a bucket's rows, the bucket column left out.
        List<JsonElement> optimized = [.. Adds(table).Where(a => a.TryGetProperty("clusteringProvider", out _))];
        Golden("clustering_buckets.stats", optimized.Select(a => a.GetProperty("stats").GetString()!).Order(StringComparer.Ordinal));
        Assert.All(optimized, a => Assert.DoesNotContain(SchemaOf(AddedFile(table, a)), e => e.Contains("bucket", StringComparison.OrdinalIgnoreCase)));
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_Handle")]
    private static extern LazyFrameHandle LazyHandle(LazyFrame lf);

    [Fact]
    public void RowsGroupedAlready_AreNotSorted_AndEachPartitionClosesWhenTheNextComes()
    {
        // Rows grouped by their key (a run per key across batches of 1000): files of the same rows as sorted ones.
        using DataFrame rows = DataFrame.From<Grouped>([.. Enumerable.Range(0, 12_000).Select(i => new Grouped(i / 1500, i))]);
        string Write(bool preGrouped)
        {
            string root = Table(preGrouped ? "grouped" : "sorted");
            Directory.CreateDirectory(root);
            var fileSystem = new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(root);
            DeltaSchema.StructField[] fields = [new() { Name = "Value", Type = new DeltaSchema.PrimitiveType("long") }];
            List<int> opened = [];
            ManagedSink.SinkResult<int> result = Released(ManagedSink.Sink(fileSystem, PolarsWrapper.LazyClone(LazyHandle(rows.Lazy())), First, KeyOf, schema => TableFiles.WriterSchema(schema, fields),
                (key, index) =>
                {
                    opened.Add(key);
                    return $"Key={key}/part-{index:D5}.parquet";
                },
                KernelWriteOptions.Default with { RowGroupSize = 1000, KeysPreGrouped = preGrouped }, approxBytesPerFile: 0));
            Assert.Equal(8, result.Files.Count);
            Assert.Equal([0, 1, 2, 3, 4, 5, 6, 7], opened); // one file per key, in the order the keys came
            return root;
        }
        string grouped = Write(preGrouped: true), sorted = Write(preGrouped: false);
        for (int key = 0; key < 8; key++)
        {
            using DataFrame a = DataFrame.ReadParquet(Path.Combine(grouped, $"Key={key}", "*.parquet"));
            using DataFrame b = DataFrame.ReadParquet(Path.Combine(sorted, $"Key={key}", "*.parquet"));
            Assert.Equal(1500, a.Height);
            Assert.True(a.Equals(b), $"key {key}");
            Assert.Equal(["Value"], a.Columns);
        }
    }

    [Fact]
    public void BatchesOfManyChunks_GroupedOrNot_WriteEachPartitionsRows()
    {
        // The engine hands concatenated frames over as batches of several chunks: some chunks grouped by their key
        // already (written as ranges), some not (gathered); one key spans chunks and batches.
        using DataFrame grouped = DataFrame.From<Grouped>([.. Enumerable.Range(0, 3000).Select(i => new Grouped(i / 700, i))]);
        using DataFrame mixed = DataFrame.From<Grouped>([.. Enumerable.Range(3000, 3000).Select(i => new Grouped(i * 7919 % 11, i))]);
        using DataFrame single = DataFrame.From<Grouped>([.. Enumerable.Range(6000, 1000).Select(i => new Grouped(4, i))]);
        using LazyFrame rows = LazyFrame.Concat([grouped.Lazy(), mixed.Lazy(), single.Lazy(), mixed.Lazy().Filter(Col("Value") % 3 != 0)]);
        string root = Table("chunks");
        Directory.CreateDirectory(root);
        var fileSystem = new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(root);
        DeltaSchema.StructField[] fields = [new() { Name = "Value", Type = new DeltaSchema.PrimitiveType("long") }];
        List<int> described = [];
        ManagedSink.SinkResult<int> result = Released(ManagedSink.Sink(fileSystem, PolarsWrapper.LazyClone(LazyHandle(rows)), First,
            row =>
            {
                int key = KeyOf(row);
                described.Add(key);
                return key;
            },
            schema => TableFiles.WriterSchema(schema, fields), (key, index) => $"Key={key}/part-{index:D5}.parquet", KernelWriteOptions.Default with { RowGroupSize = 1000 }, approxBytesPerFile: 0));
        // Each key described once, in the order the keys first came; one file each.
        using DataFrame all = rows.Collect();
        long[] firstCame = [.. ((Apache.Arrow.Int64Array)Polars.NET.Core.Arrow.ArrowFfiBridge.ExportDataFrame(Handle(all)).Column(0)).Values.ToArray().Distinct()];
        Assert.Equal(firstCame.Select(k => (int)k), described);
        Assert.Equal(11, result.Files.Count);
        foreach (int key in described)
        {
            using DataFrame written = DataFrame.ReadParquet(Path.Combine(root, $"Key={key}", "*.parquet"));
            using DataFrame expected = all.Filter(Col("Key") == key).Select(Col("Value"));
            Assert.True(expected.Equals(written), $"key {key}: the rows, in their order"); // a stable grouping keeps the order
        }
    }

    [Fact]
    public void AFailureWithManyFilesOpen_LeavesNoFileAndNoCommit()
    {
        using DataFrame rows = Typed(300_000);
        string table = Table("failed_partitioned");
        using (DataFrame first = Typed(10)) first.Lazy().WithColumns((Col("Id") % 50).Alias("Part")).SinkDelta(table, partitionBy: "Part");
        string[] before = AllFiles(table);
        LazyFrame failing = rows.Lazy()
            .WithColumns((Col("Id") % 50).Alias("Part"), When(Col("Id") == 250_000).Then(Lit(1000)).Otherwise(Col("Tiny")).Cast(DataType.Int8, strict: true).Alias("Tiny"));
        Assert.ThrowsAny<Exception>(() => failing.SinkDelta(table, partitionBy: "Part", mode: DeltaSaveMode.Append));
        Assert.Equal(before, AllFiles(table)); // no data file, no temporary file, no commit
        Assert.Single(Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json"));
    }

    [Fact]
    public void FilesBeyondTheMemoryBudget_EndTheirRowGroupsEarly()
    {
        // 40 partitions, each file holding its pages until its row group ends: a budget of 2 MiB ends row groups early
        // (on a local disk, that is enough: the pages go to the file); the rows are all there.
        using DataFrame rows = Typed(200_000);
        string table = Table("budget");
        WithBudget(2 << 20, () => rows.Lazy().WithColumns((Col("Id") % 40).Alias("Part")).SinkDelta(table, partitionBy: "Part"));
        Assert.Equal(40, Adds(table).Count);
        using DataFrame read = DataFrame.ReadDelta(table).Drop("Part").Sort("Id");
        Assert.True(read.Equals(rows), "the table holds other rows");
        // The largest files' row groups were ended (until the rest fit).
        Assert.Contains(DataFiles(table), f =>
        {
            using ParquetFile file = ParquetFile.Open(f);
            return file.Metadata.RowGroups.Count > 1;
        });
    }

    private static void WithBudget(long bytes, Action write)
    {
        ManagedSink.MemoryBudgetOverride = bytes;
        try
        {
            write();
        }
        finally
        {
            ManagedSink.MemoryBudgetOverride = null;
        }
    }

    /// <summary>
    /// A local directory whose files are held in memory until committed (as a cloud upload holds its parts); creating a
    /// file whose path holds <paramref name="refused"/> fails.
    /// </summary>
    private sealed class BufferingFileSystem(string root, string? refused = null) : Kaminari.Seseragi.Lakehouse.Engine.IWritableFileSystem
    {
        private readonly Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem _disk = new(root);

        public ValueTask<IReadOnlyList<Kaminari.Seseragi.Lakehouse.Engine.FileEntry>> ListAsync(string directory, string? startFrom, bool async,
            CancellationToken cancellationToken) =>
            _disk.ListAsync(directory, startFrom, async, cancellationToken);
        public ValueTask<bool> TryReadAllAsync(string path, System.Buffers.IBufferWriter<byte> into, bool async, CancellationToken cancellationToken) =>
            _disk.TryReadAllAsync(path, into, async, cancellationToken);
        public ValueTask<Kaminari.Seseragi.Lakehouse.Engine.FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version,
            bool async, CancellationToken cancellationToken) =>
            _disk.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);
        public ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
            refused is not null && path.Contains(refused, StringComparison.Ordinal)
                ? throw new IOException($"Refused to create {path}.")
                : _disk.TryCreateAsync(path, content, async, cancellationToken);
        public ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken) =>
            _disk.OverwriteAsync(path, content, async, cancellationToken);
        public ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken) => _disk.DeleteAsync(path, async, cancellationToken);
        public ValueTask<IReadOnlyList<Kaminari.Seseragi.Lakehouse.Engine.FileEntry>> ListAllAsync(string directory, bool async,
            CancellationToken cancellationToken) =>
            _disk.ListAllAsync(directory, async, cancellationToken);
    }

    [Fact]
    public void FilesBeyondTheMemoryBudget_CloseEarly_WhenTheirStreamsHoldTheBytes()
    {
        // Streams holding whole files: ending row groups frees nothing, so the largest files close early (more files
        // than partitions, every row in one of them once).
        using DataFrame rows = DataFrame.From<Grouped>([.. Enumerable.Range(0, 100_000).Select(i => new Grouped(i % 20, i))]);
        string root = Table("buffered");
        Directory.CreateDirectory(root);
        DeltaSchema.StructField[] fields = [new() { Name = "Value", Type = new DeltaSchema.PrimitiveType("long") }];
        ManagedSink.SinkResult<int> result = null!;
        WithBudget(256 << 10, () => result = Released(ManagedSink.Sink(new BufferingFileSystem(root), PolarsWrapper.LazyClone(LazyHandle(rows.Lazy())), First,
            KeyOf, schema => TableFiles.WriterSchema(schema, fields), (key, index) => $"Key={key}/part-{index:D5}.parquet", KernelWriteOptions.Default with { RowGroupSize = 5000 }, approxBytesPerFile: 0)));
        // Every early close but those of partitions with no rows after it opened another file.
        Assert.True(result.ClosedForMemory > 0);
        Assert.InRange(result.Files.Count, 21, 20 + result.ClosedForMemory);
        using DataFrame read = DataFrame.ReadParquet(Path.Combine(root, "**", "*.parquet"));
        Assert.Equal(100_000, read.Height);
        Assert.Equal(100_000, read["Value"].NUnique());
    }

    [Fact]
    public void AFileThatFailsToBePublished_FailsTheSink()
    {
        // Files are published while the next rows are written: a failure among them is not lost.
        using DataFrame rows = DataFrame.From<Grouped>([.. Enumerable.Range(0, 20_000).Select(i => new Grouped(i % 4, i))]);
        string root = Table("refused");
        Directory.CreateDirectory(root);
        DeltaSchema.StructField[] fields = [new() { Name = "Value", Type = new DeltaSchema.PrimitiveType("long") }];
        var e = Assert.Throws<IOException>(() => ManagedSink.Sink(new BufferingFileSystem(root, refused: "Key=2/"), PolarsWrapper.LazyClone(LazyHandle(rows.Lazy())),
            First, KeyOf, schema => TableFiles.WriterSchema(schema, fields), (key, index) => $"Key={key}/part-{index:D5}.parquet", KernelWriteOptions.Default, approxBytesPerFile: 0));
        Assert.Contains("Key=2/part-00000.parquet", e.Message);
        Assert.False(Directory.Exists(Path.Combine(root, "Key=2")));
    }

    /// <summary>The sink's result with its files' footers (native bytes, the caller's) released: the tests look at the rest.</summary>
    private static ManagedSink.SinkResult<int> Released(ManagedSink.SinkResult<int> result)
    {
        result.Release();
        return result;
    }

    [Fact]
    public void TheMemoryBudget_IsAnEighthOfTheMemoryAvailable_OrWhatTheVariableSays()
    {
        const long Available = 32L << 30;
        Assert.Equal(4L << 30, ManagedSink.Budget(null, Available));
        Assert.Equal(4L << 30, ManagedSink.Budget(" ", Available));
        Assert.Equal(256L << 20, ManagedSink.Budget(null, 1L << 30)); // at least 256 MiB
        Assert.Equal(2L << 30, ManagedSink.Budget("2GiB", Available));
        Assert.Equal(512L << 20, ManagedSink.Budget("512 MiB", Available));
        Assert.Equal(8L << 30, ManagedSink.Budget("25%", Available));
        Assert.Equal(4L << 30, ManagedSink.Budget(" 12.5 % ", Available));
        foreach (string wrong in (string[])["0", "0%", "150%", "lots", "-1GiB"])
            Assert.Contains(ManagedSink.MemoryVariable, Assert.Throws<ArgumentException>(() => ManagedSink.Budget(wrong, Available)).Message);

        // The variable, read when a sink starts (this project runs its tests one at a time: the process environment).
        string? before = Environment.GetEnvironmentVariable(ManagedSink.MemoryVariable);
        try
        {
            Environment.SetEnvironmentVariable(ManagedSink.MemoryVariable, "3GiB");
            Assert.Equal(3L << 30, ManagedSink.MemoryBudget);
            Environment.SetEnvironmentVariable(ManagedSink.MemoryVariable, null);
            Assert.Equal(ManagedSink.Budget(null, GC.GetGCMemoryInfo().TotalAvailableMemoryBytes), ManagedSink.MemoryBudget);
        }
        finally
        {
            Environment.SetEnvironmentVariable(ManagedSink.MemoryVariable, before);
        }
    }

    [Fact]
    public void OnTheNativeObjectStore_FilesAreHeldWhole_WithinTheBudget_AndMapsAreWritten()
    {
        // The native object store (a cloud URL's where no managed client takes it; here forced, at a file:// root)
        // cannot stream: each file is held in native memory until it is closed, within the memory budget, and then put
        // whole. Map columns are written as Parquet maps there too (the engine's own sink refused them).
        string table = Table("native_store");
        Directory.CreateDirectory(table);
        using var store = new ObjectStoreFileSystem("file://" + table, backend: ObjectStoreBackend.Native);
        Assert.Equal("native", store.Implementation);
        static DeltaSchema.StructField F(string name, DeltaSchema.DeltaType type) => new() { Name = name, Type = type };
        DeltaSchema.StructField[] fields =
        [
            F("Id", new DeltaSchema.PrimitiveType("long")),
            F("Tags", new DeltaSchema.MapType(new DeltaSchema.PrimitiveType("string"), new DeltaSchema.PrimitiveType("long"), true)),
        ];
        using DataFrame rows = DataFrame.From<Tagged>([.. Enumerable.Range(0, 200_000).Select(i => new Tagged(i, i % 20, [new Tag($"k{i % 3}", i)]))]);
        using LazyFrame ordered = rows.Lazy().Select(Col("Part"), Col("Id"), Col("Tags")); // the keys, then the data columns
        ManagedSink.SinkResult<int> result = null!;
        WithBudget(64 << 10, () => result = Released(ManagedSink.Sink(store, PolarsWrapper.LazyClone(LazyHandle(ordered)), First,
            KeyOf, schema => TableFiles.WriterSchema(schema, fields), (part, index) => $"Part={part}/part-{index:D5}.parquet", KernelWriteOptions.Default, approxBytesPerFile: 0)));
        Assert.True(result.ClosedForMemory > 0);
        Assert.True(result.Files.Count > 20, $"{result.Files.Count} files: some closed early for the budget");
        string[] files = Directory.GetFiles(table, "*.parquet", SearchOption.AllDirectories);
        Assert.Equal(result.Files.Count, files.Length);
        using (ParquetFile file = ParquetFile.Open(files[0]))
            Assert.Contains(file.Metadata.Thrift!.Schema, e => e.LogicalType?.Kind == Kaminari.Seseragi.Files.Parquet.Metadata.LogicalTypeKind.Map);
        using DataFrame read = DataFrame.ReadParquet(Path.Combine(table, "**", "*.parquet")).Sort("Id");
        Assert.Equal(200_000, read.Height);
        // The entries, named Key and Value in the data, are the map's keys and values.
        using DataFrame first = read.Head(2).Select(
            Col("Tags").MapOps.Keys().List.First().Alias("K"), Col("Tags").MapOps.Values().List.First().Alias("V"));
        Assert.Equal(["k0", "k1"], first["K"].ToArray<string>());
        Assert.Equal([0L, 1L], first["V"].ToArray<long>());
    }

    [Fact]
    public void DataMaps_AreListsOfTwoFieldStructs_WhereTheTableHasMaps()
    {
        static DeltaSchema.PrimitiveType P(string name) => new(name);
        static DeltaSchema.StructField F(string name, DeltaSchema.DeltaType type) => new() { Name = name, Type = type };
        static DeltaSchema.ArrayType Entries(DeltaSchema.DeltaType key, DeltaSchema.DeltaType value) =>
            new(new DeltaSchema.StructType([F("key", key), F("value", value)]), true);
        var table = new DeltaSchema.StructType(
        [
            F("m", new DeltaSchema.MapType(P("string"), P("long"), true)),
            F("s", new DeltaSchema.StructType([F("inner", new DeltaSchema.MapType(P("integer"), P("string"), false))])),
            F("a", new DeltaSchema.ArrayType(new DeltaSchema.MapType(P("string"), new DeltaSchema.MapType(P("string"), P("double"), true), true), true)),
            F("pairs", new DeltaSchema.ArrayType(new DeltaSchema.StructType([F("x", P("long")), F("y", P("long"))]), true)),
        ]);
        var data = new DeltaSchema.StructType(
        [
            F("m", new DeltaSchema.ArrayType(new DeltaSchema.StructType([F("k", P("string")), F("v", P("integer"))]), true)), // names by position
            F("s", new DeltaSchema.StructType([F("inner", Entries(P("integer"), P("string")))])),
            F("a", new DeltaSchema.ArrayType(Entries(P("string"), Entries(P("string"), P("double"))), true)),
            F("pairs", new DeltaSchema.ArrayType(new DeltaSchema.StructType([F("x", P("long")), F("y", P("long"))]), true)),
            F("extra", Entries(P("string"), P("long"))), // not in the table: left as it is
        ]);
        DeltaSchema.StructType shaped = DeltaSchema.TableSpelling.WithTableMaps(data, table);
        Assert.Equal("map<string,integer>", shaped.Field("m")!.Type.ToString());
        Assert.Equal("struct<inner:map<integer,string>>", shaped.Field("s")!.Type.ToString());
        Assert.Equal("array<map<string,map<string,double>>>", shaped.Field("a")!.Type.ToString());
        Assert.Equal("array<struct<x:long,y:long>>", shaped.Field("pairs")!.Type.ToString());
        Assert.Equal("array<struct<key:string,value:long>>", shaped.Field("extra")!.Type.ToString());
        // A list of structs of other widths stays a list: the schema check refuses it against the map.
        var wide = new DeltaSchema.StructType([F("m", new DeltaSchema.ArrayType(new DeltaSchema.StructType([F("k", P("string")), F("v", P("long")), F("w", P("long"))]), true))]);
        Assert.IsType<DeltaSchema.ArrayType>(DeltaSchema.TableSpelling.WithTableMaps(wide, table).Field("m")!.Type);
    }

    private static readonly ManagedSink.Keys First = new(1, EmptyIsNull: true);

    private static int KeyOf(Kaminari.Seseragi.Files.PartitionRow? row) => (int)((Apache.Arrow.Int64Array)row!.Value.Keys[0]).Values[row.Value.Row];

    [Fact]
    public void TheWriterSchema_CarriesTheFieldIds_IntoArrowMaps()
    {
        // As Polars 2.2 exports a table's columns: maps as Arrow maps, written as maps as they come (none to name),
        // the table's ids reaching the struct fields of their values at any depth.
        static ArrowTypes.MapType Map(ArrowTypes.IArrowType value) =>
            new(new ArrowField("key", ArrowTypes.StringType.Default, false), new ArrowField("value", value, true));
        static ArrowTypes.StructType Struct(string name) => new([new ArrowField(name, ArrowTypes.Int32Type.Default, true)]);
        var exported = new Apache.Arrow.Schema(
        [
            new ArrowField("col-m", Map(Struct("col-v")), true),
            new ArrowField("col-s", new ArrowTypes.StructType([new ArrowField("col-sm", Map(ArrowTypes.Int32Type.Default), true)]), true),
            new ArrowField("col-mm", Map(Map(Struct("col-w"))), true),
        ], null);
        static DeltaSchema.MapType DeltaMap(DeltaSchema.DeltaType value) => new(new DeltaSchema.PrimitiveType("string"), value, true);
        static DeltaSchema.StructField Field(string name, string physical, int id, DeltaSchema.DeltaType type) => new()
        {
            Name = name, Type = type,
            Metadata = new Dictionary<string, string> { [DeltaSchema.StructField.PhysicalNameKey] = physical, [DeltaSchema.StructField.ColumnIdKey] = $"{id}" },
        };
        var integer = new DeltaSchema.PrimitiveType("integer");
        DeltaSchema.StructField[] fields =
        [
            Field("m", "col-m", 1, DeltaMap(new DeltaSchema.StructType([Field("v", "col-v", 7, integer)]))),
            Field("s", "col-s", 2, new DeltaSchema.StructType([Field("sm", "col-sm", 3, DeltaMap(integer))])),
            Field("mm", "col-mm", 6, DeltaMap(DeltaMap(new DeltaSchema.StructType([Field("w", "col-w", 9, integer)])))),
        ];
        var (schema, maps) = Kaminari.Seseragi.Lakehouse.Delta.DataFiles.WriterSchema(exported, fields);
        Assert.Null(maps);

        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, schema, leaveOpen: true)) writer.Complete();
        stream.Position = 0;
        using ParquetFile file = ParquetFile.Open(stream);
        var elements = file.Metadata.Thrift!.Schema;
        Assert.Equal(4, elements.Count(e => e.LogicalType?.Kind == Kaminari.Seseragi.Files.Parquet.Metadata.LogicalTypeKind.Map));
        Assert.Equal((1, 3, 6), (elements.Single(e => e.Name == "col-m").FieldId, elements.Single(e => e.Name == "col-sm").FieldId, elements.Single(e => e.Name == "col-mm").FieldId));
        Assert.Equal((7, 9), (elements.Single(e => e.Name == "col-v").FieldId, elements.Single(e => e.Name == "col-w").FieldId));
    }

    [Fact]
    public void TheWriterSchema_NamesTheMaps_AndCarriesTheFieldIds()
    {
        // As the engine exports a table's columns: maps as large lists of key/value structs, at the top, in a struct,
        // as a list's element and as a map's value.
        static ArrowField Entries(ArrowTypes.IArrowType value) =>
            new("entries", new ArrowTypes.StructType([new ArrowField("key", ArrowTypes.StringType.Default, true), new ArrowField("value", value, true)]), false);
        static ArrowTypes.LargeListType MapLike(ArrowTypes.IArrowType value) => new(Entries(value));
        var exported = new Apache.Arrow.Schema(
        [
            new ArrowField("col-m", MapLike(ArrowTypes.Int32Type.Default), true),
            new ArrowField("col-s", new ArrowTypes.StructType([new ArrowField("col-sm", MapLike(ArrowTypes.Int32Type.Default), true), new ArrowField("col-x", ArrowTypes.Int64Type.Default, true)]), true),
            new ArrowField("col-a", new ArrowTypes.LargeListType(new ArrowField("item", MapLike(ArrowTypes.Int32Type.Default), true)), true),
            new ArrowField("col-mm", MapLike(MapLike(ArrowTypes.Int32Type.Default)), true),
            new ArrowField("_change_type", ArrowTypes.StringType.Default, true),
        ], null);
        static DeltaSchema.MapType Map(DeltaSchema.DeltaType value) => new(new DeltaSchema.PrimitiveType("string"), value, true);
        static DeltaSchema.StructField Field(string name, string physical, int id, DeltaSchema.DeltaType type) => new()
        {
            Name = name, Type = type,
            Metadata = new Dictionary<string, string> { [DeltaSchema.StructField.PhysicalNameKey] = physical, [DeltaSchema.StructField.ColumnIdKey] = $"{id}" },
        };
        var integer = new DeltaSchema.PrimitiveType("integer");
        DeltaSchema.StructField[] fields =
        [
            Field("m", "col-m", 1, Map(integer)),
            Field("s", "col-s", 2, new DeltaSchema.StructType([Field("sm", "col-sm", 3, Map(integer)), Field("x", "col-x", 4, new DeltaSchema.PrimitiveType("long"))])),
            Field("a", "col-a", 5, new DeltaSchema.ArrayType(Map(integer), true)),
            Field("mm", "col-mm", 6, Map(Map(integer))),
        ];
        var (schema, maps) = Kaminari.Seseragi.Lakehouse.Delta.DataFiles.WriterSchema(exported, fields);
        Assert.Equal(["col-a[]", "col-m", "col-mm", "col-mm.value", "col-s.col-sm"], maps!.Order());
        Assert.Equal([1, 2, 5, 6, null], schema.FieldsList.Select(Kaminari.Sazanami.Arrow.TypeSystem.ArrowFieldIds.Of));
        var nested = (ArrowTypes.StructType)schema.FieldsList[1].DataType;
        Assert.Equal([3, 4], nested.Fields.Select(Kaminari.Sazanami.Arrow.TypeSystem.ArrowFieldIds.Of));

        // Written with them: maps in the file, ids on their fields.
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, schema, new ParquetWriteOptions { MapColumns = maps }, leaveOpen: true)) writer.Complete();
        stream.Position = 0;
        using ParquetFile file = ParquetFile.Open(stream);
        var elements = file.Metadata.Thrift!.Schema;
        Assert.Equal(5, elements.Count(e => e.LogicalType?.Kind == Kaminari.Seseragi.Files.Parquet.Metadata.LogicalTypeKind.Map));
        Assert.Equal(3, elements.Single(e => e.Name == "col-sm").FieldId);
    }

    private sealed record Inner(int A, string? B);

    private sealed record Keys(long Id, string? PStr, int PInt, long PLong, DateOnly PDate, DateTime PTs, bool PBool, decimal PDec, string Text, double? PFloat);

    private sealed record Grouped(long Key, long Value);

    private sealed record NonFinite(long Id, double? D, float? F);

    private sealed record Tag(string Key, long Value);

    private sealed record Tagged(long Id, long Part, List<Tag> Tags);

    private sealed record Row(long Id, sbyte Tiny, short Small, int Int, float Single, double Double, decimal Money, string? Text,
        bool Flag, DateOnly Day, DateTimeOffset At, List<int>? Numbers, Inner? Nested)
    {
        public static Row Of(int i) => new(i, (sbyte)(i % 100), (short)(i % 30_000), i * 7, i / 3f, i / 7d, i * 1.25m,
            i % 5 == 0 ? null : i % 7 == 0 ? $"{new string('w', 80)}-{i}" : $"text-{i}",
            i % 2 == 0, DateOnly.FromDayNumber(738_000 + i % 5000), DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000 + i * 1000L),
            i % 6 == 0 ? null : [i, i + 1], i % 9 == 0 ? null : new Inner(i, i % 3 == 0 ? null : $"b{i}"));
    }
}
