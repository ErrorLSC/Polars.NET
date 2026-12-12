using Seseragi.Lakehouse.Tests.Iceberg;

namespace Polars.CSharp.Tests;

/// <summary>
/// Compactions write several groups of files at once (Iceberg's file groups, Delta's bins): when one group fails, the
/// files the others wrote meanwhile (finished before it, running beside it, or started after it) are deleted too, and
/// nothing is committed. (Their order and outcome against one group at a time: Polars.Config.Tests' RewriteGroupsTests.)
/// </summary>
public class CompactionGroupsTests
{
    private sealed record Row(long id, string part);

    private const int Parts = 12;

    /// <summary>Six appends of one row per partition: six files in each of twelve partitions.</summary>
    private static DataFrame Rows(int append) =>
        DataFrame.From<Row>([.. Enumerable.Range(0, Parts).Select(p => new Row(append * Parts + p, $"p{p:D2}"))]);

    private static string[] Files(string table) =>
        [.. Directory.EnumerateFiles(table, "*", SearchOption.AllDirectories).Select(f => Path.GetRelativePath(table, f)).Order(StringComparer.Ordinal)];

    /// <summary>A data file of the partition given, its bytes replaced by bytes no reader takes.</summary>
    private static void Spoil(string table, string part)
    {
        string file = Directory.EnumerateFiles(table, "*.parquet", SearchOption.AllDirectories).Where(f => f.Contains($"part={part}")).Order(StringComparer.Ordinal).First();
        File.WriteAllBytes(file, [.. Enumerable.Repeat((byte)7, (int)new FileInfo(file).Length)]);
    }

    [Fact]
    public void Iceberg_group_that_fails_leaves_no_file_of_any_group_behind()
    {
        using var dir = new TempDirectory("compaction-groups-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")]);
        for (int i = 0; i < 6; i++)
        {
            using DataFrame rows = Rows(i);
            rows.WriteIceberg(table);
        }
        Spoil(table, "p07");
        string[] before = Files(table);

        Assert.ThrowsAny<Exception>(() => Iceberg.RewriteDataFiles(table));

        Assert.Equal(before, Files(table));
    }

    [Fact]
    public void Delta_bin_that_fails_leaves_no_file_of_any_bin_behind()
    {
        using var dir = new TempDirectory("compaction-groups-");
        string table = Path.Combine(dir.Path, "t");
        for (int i = 0; i < 6; i++)
        {
            using DataFrame rows = Rows(i);
            rows.WriteDelta(table, partitionBy: "part");
        }
        Spoil(table, "p07");
        string[] before = Files(table);

        Assert.ThrowsAny<Exception>(() => Delta.Optimize(table));

        Assert.Equal(before, Files(table));
    }
}
