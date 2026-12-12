#nullable enable
using System.Globalization;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using Polars.NET.Core.Storage;

namespace Polars.CSharp.Tests;

/// <summary>
/// Row lineage read through the engine (format version 3): every snapshot and branch of the lineage corpus (Spark 4.1 +
/// Iceberg 1.12: appends, deletion vectors, merge-on-read and copy-on-write updates and merges, compaction, manifest
/// rewrites, an upgraded v2 table with position deletes, branches, partitions) against the <c>_row_id</c> and
/// <c>_last_updated_sequence_number</c> Spark reads; the columns' place, projections, filters, counts; refusals.
/// </summary>
public sealed class IcebergRowLineageTests
{
    public static TheoryData<string, int> Snapshots()
    {
        TheoryData<string, int> data = [];
        foreach (JsonProperty table in IcebergCorpus.LineageTables.EnumerateObject())
        {
            for (int i = 0; i < table.Value.GetProperty("snapshots").GetArrayLength(); i++) data.Add(table.Name, i);
        }
        return data;
    }

    public static TheoryData<string, string> Refs()
    {
        TheoryData<string, string> data = [];
        foreach (JsonProperty table in IcebergCorpus.LineageTables.EnumerateObject())
        {
            foreach (JsonProperty r in table.Value.GetProperty("refs").EnumerateObject()) data.Add(table.Name, r.Name);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Snapshots))]
    public void EachSnapshotReadsTheLineageSparkReads(string table, int index)
    {
        JsonElement snapshot = IcebergCorpus.LineageTables.GetProperty(table).GetProperty("snapshots")[index];
        using var lf = Scan(table, snapshot.GetProperty("id").GetInt64());
        Assert.Equal(Expected(snapshot.GetProperty("rows")), Lineage(lf));
        Assert.Equal(Expected(snapshot.GetProperty("rows")), Lineage(lf, eager: true));
    }

    [Theory]
    [MemberData(nameof(Refs))]
    public void EachBranchReadsTheLineageSparkReads(string table, string branch)
    {
        using var lf = Scan(table, reference: branch);
        Assert.Equal(Expected(IcebergCorpus.LineageTables.GetProperty(table).GetProperty("refs").GetProperty(branch)), Lineage(lf));
    }

    [Fact]
    public void TheColumnsComeAfterTheTablesAndBeforeThePathColumn()
    {
        using var lf = Scan("mor", pathColumn: "_file");
        using DataFrame df = lf.Collect();
        Assert.Equal(["id", "s", "_row_id", "_last_updated_sequence_number", "_file"], df.Columns);
        Assert.Equal(DataType.Int64, df["_row_id"].DataType);
        Assert.Equal(DataType.Int64, df["_last_updated_sequence_number"].DataType);
    }

    [Fact]
    public void ProjectionsFiltersAndCountsSeeTheColumns()
    {
        List<long[]> all = Expected(IcebergCorpus.LineageTables.GetProperty("mor").GetProperty("refs").GetProperty("main"));
        using var lf = Scan("mor");
        // The row ids alone (no table column read), filtered by a row id and by a sequence number, and counted.
        using (DataFrame ids = lf.Select(Col("_row_id")).Sort("_row_id").Collect())
            Assert.Equal(all.Select(static r => r[1]).Order(), ids["_row_id"].ToArray<long?>().Select(static v => v!.Value));
        long someId = all[1][1], someSequence = all[2][2];
        using (DataFrame one = lf.Filter(Col("_row_id") == Lit(someId)).Collect())
            Assert.Equal([all[1][0]], one["id"].ToArray<int?>().Select(static v => (long)v!.Value));
        using (DataFrame bySequence = lf.Filter(Col("_last_updated_sequence_number") == Lit(someSequence)).Sort("id").Collect())
            Assert.Equal(all.Where(r => r[2] == someSequence).Select(static r => r[0]), bySequence["id"].ToArray<int?>().Select(static v => (long)v!.Value));
        using DataFrame count = lf.Select(Len()).Collect();
        Assert.Equal(all.Count, Convert.ToInt64(count[0, 0], CultureInfo.InvariantCulture));
    }

    [Fact]
    public void FiltersOfFilesThatHoldNoLineageColumnsSeeTheComputedValues()
    {
        // "appends": files of new rows only (no _row_id column in them): a filter on the lineage columns sees the ids and
        // sequence numbers the scan makes, not the files' (absent) columns.
        List<long[]> all = Expected(IcebergCorpus.LineageTables.GetProperty("appends").GetProperty("refs").GetProperty("main"));
        using var lf = Scan("appends");
        foreach (var (filter, keep) in ((Expr, Func<long[], bool>)[])[
                     (Col("_row_id") == Lit(4L), static r => r[1] == 4),
                     (Col("_last_updated_sequence_number") == Lit(2L), static r => r[2] == 2),
                     (Col("_row_id") >= Lit(2L) & Col("_row_id") < Lit(5L), static r => r[1] is >= 2 and < 5)])
        {
            using DataFrame df = lf.Filter(filter).Collect();
            Assert.Equal(all.Where(keep).Select(static r => r[0]).Order(), df["id"].ToArray<int?>().Select(static v => (long)v!.Value).Order());
            Assert.NotEqual(0, df.Height);
        }
    }

    [Fact]
    public void ATableWithoutDataFilesHasTheColumnsToo()
    {
        using var dir = new TempDirectory("iceberg-lineage-empty-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Plain>(), properties: new Dictionary<string, string> { ["format-version"] = "3" });
        using DataFrame df = DataFrame.ReadIceberg(table, includeRowLineage: true);
        Assert.Equal(["id", "_row_id", "_last_updated_sequence_number"], df.Columns);
        Assert.Equal(0, df.Height);
    }

    private sealed record Plain(long id);

    [Fact]
    public void ATableOfAnEarlierFormatVersionIsRefused()
    {
        var error = Assert.Throws<IcebergException>(() => IcebergKernelScan.Scan(IcebergCorpus.Storage("types_v2"), null, null, null, null, null,
            IcebergCorpus.Map, CloudArgs.Local, "types_v2", hooks: new IcebergKernelScan.ScanHooks(RowLineage: true)).Dispose());
        Assert.Contains("format version 2", error.Message);
        Assert.Contains("UpgradeFormatVersion", error.Message);
    }

    private static LazyFrame Scan(string table, long? snapshotId = null, string? reference = null, string? pathColumn = null) =>
        new(IcebergKernelScan.Scan(IcebergCorpus.LineageStorage(table), null, snapshotId, reference, null, pathColumn, IcebergCorpus.Map, CloudArgs.Local, table,
            hooks: new IcebergKernelScan.ScanHooks(RowLineage: true)));

    /// <summary>The rows as <c>[id, row id, sequence]</c> by id (-1 for a null).</summary>
    private static List<long[]> Lineage(LazyFrame lf, bool eager = false)
    {
        using DataFrame df = eager ? lf.CollectEagerRead() : lf.Collect();
        int?[] ids = df["id"].ToArray<int?>();
        long?[] rowIds = df["_row_id"].ToArray<long?>(), sequences = df["_last_updated_sequence_number"].ToArray<long?>();
        return [.. Enumerable.Range(0, ids.Length).Select(i => (long[])[ids[i]!.Value, rowIds[i] ?? -1, sequences[i] ?? -1]).OrderBy(static r => r[0])];
    }

    private static List<long[]> Expected(JsonElement rows) =>
        [.. rows.EnumerateArray().Select(static r => r.EnumerateArray().Select(static v => v.ValueKind == JsonValueKind.Null ? -1 : v.GetInt64()).ToArray())
            .OrderBy(static r => r[0])];
}
