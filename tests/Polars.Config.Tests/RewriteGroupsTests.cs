using System.Text.Json;
using Polars.CSharp;
using Polars.NET.Core.IO;
using static Polars.CSharp.Polars;

namespace Polars.Config.Tests;

/// <summary>
/// Compactions write several groups of files at once (<see cref="RewriteGroups.AtOnce"/>, process-wide, hence here):
/// they commit the same files in the same order as one group at a time — Iceberg's added manifest entries, Delta's add
/// actions, each with its partition, rows and size.
/// </summary>
public sealed class RewriteGroupsTests : IDisposable
{
    private sealed record Row(long id, string part, double v);

    private const int Parts = 12;

    private readonly string _dir = Directory.CreateTempSubdirectory("rewrite-groups-").FullName;

    public void Dispose() => Directory.Delete(_dir, true);

    /// <summary>Six appends of a hundred rows per partition: six files in each of twelve partitions.</summary>
    private static DataFrame Rows(int append) =>
        DataFrame.From<Row>([.. Enumerable.Range(0, Parts * 100).Select(i => new Row(append * Parts * 100 + i, $"p{i % Parts:D2}", i * 0.25))]);

    /// <summary>Runs <paramref name="rewrite"/> with <paramref name="atOnce"/> groups at a time.</summary>
    private static void With(int atOnce, Action rewrite)
    {
        int was = RewriteGroups.AtOnce;
        RewriteGroups.AtOnce = atOnce;
        try
        {
            rewrite();
        }
        finally
        {
            RewriteGroups.AtOnce = was;
        }
    }

    /// <summary>The data files the current snapshot added, in its manifests' order: partition, rows, size.</summary>
    private static string[] IcebergAdded(string table)
    {
        string metadata = Directory.EnumerateFiles(Path.Combine(table, "metadata"), "*.metadata.json").MaxBy(f => File.GetLastWriteTimeUtc(f))!;
        using JsonDocument m = JsonDocument.Parse(File.ReadAllBytes(metadata));
        long current = m.RootElement.GetProperty("current-snapshot-id").GetInt64();
        string list = m.RootElement.GetProperty("snapshots").EnumerateArray().First(s => s.GetProperty("snapshot-id").GetInt64() == current)
            .GetProperty("manifest-list").GetString()!;
        using DataFrame manifests = DataFrame.ReadAvro(list);
        List<string> added = [];
        foreach (string manifest in manifests["manifest_path"].ToArray<string>())
        {
            using DataFrame entries = DataFrame.ReadAvro(manifest);
            using DataFrame files = entries.Filter(Col("status") == 1)
                .Select(Col("data_file").Struct.Field("partition").Struct.Field("part").Alias("part"),
                        Col("data_file").Struct.Field("record_count").Alias("rows"),
                        Col("data_file").Struct.Field("file_size_in_bytes").Alias("size"));
            string[] parts = files["part"].ToArray<string>();
            long[] rows = files["rows"].ToArray<long>(), sizes = files["size"].ToArray<long>();
            added.AddRange(parts.Select((p, i) => $"{p} {rows[i]} {sizes[i]}"));
        }
        return [.. added];
    }

    /// <summary>The add actions of the table's last commit, in order: partition, rows, size.</summary>
    private static string[] DeltaAdded(string table)
    {
        string commit = Directory.EnumerateFiles(Path.Combine(table, "_delta_log"), "*.json").Max(StringComparer.Ordinal)!;
        List<string> added = [];
        foreach (string line in File.ReadLines(commit))
        {
            using JsonDocument d = JsonDocument.Parse(line);
            if (!d.RootElement.TryGetProperty("add", out JsonElement add)) continue;
            using JsonDocument stats = JsonDocument.Parse(add.GetProperty("stats").GetString()!);
            added.Add($"{add.GetProperty("partitionValues").GetProperty("part").GetString()} {stats.RootElement.GetProperty("numRecords").GetInt64()} {add.GetProperty("size").GetInt64()}");
        }
        return [.. added];
    }

    [Fact]
    public void Iceberg_groups_side_by_side_commit_what_one_at_a_time_commits()
    {
        string[] Compacted(int atOnce)
        {
            string table = Path.Combine(_dir, $"ice{atOnce}");
            Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")]);
            for (int i = 0; i < 6; i++)
            {
                using DataFrame rows = Rows(i);
                rows.WriteIceberg(table);
            }
            With(atOnce, () => Iceberg.RewriteDataFiles(table));
            return IcebergAdded(table);
        }

        string[] alone = Compacted(1);
        Assert.Equal(Parts, alone.Length);
        Assert.Equal(alone, Compacted(4));
    }

    [Fact]
    public void Delta_bins_side_by_side_commit_what_one_at_a_time_commits()
    {
        string[] Optimized(int atOnce)
        {
            string table = Path.Combine(_dir, $"delta{atOnce}");
            for (int i = 0; i < 6; i++)
            {
                using DataFrame rows = Rows(i);
                rows.WriteDelta(table, partitionBy: "part");
            }
            With(atOnce, () => Delta.Optimize(table));
            return DeltaAdded(table);
        }

        string[] alone = Optimized(1);
        Assert.Equal(Parts, alone.Length);
        Assert.Equal(alone, Optimized(4));
    }
}
