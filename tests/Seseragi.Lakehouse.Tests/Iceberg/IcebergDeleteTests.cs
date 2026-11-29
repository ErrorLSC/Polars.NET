using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Row-level deletes against Spark's reads of the corpus, every snapshot: v2 position delete files (merge-on-read
/// DELETE, UPDATE and MERGE, deletes in files of two partition specs), v3 deletion vectors (Puffin), equality deletes
/// (Java-written: one column, two columns, null keys, a row inserted again after its delete, per partition, under an
/// older partition spec); the scan's matching of delete files to data files (spec, partition, sequence numbers).
/// </summary>
public sealed class IcebergDeleteTests
{
    /// <summary>Every case of the tables with deletes.</summary>
    public static TheoryData<string, string> DeleteCases()
    {
        var data = new TheoryData<string, string>();
        foreach (string table in IcebergReadTests.WithDeletes)
        {
            foreach (JsonElement c in IcebergCorpus.Table(table).GetProperty("cases").EnumerateArray()) data.Add(table, c.GetProperty("name").GetString()!);
        }
        return data;
    }

    private static bool HasEqualityDeletes(string table, string @case)
    {
        (TableScan scan, var dataset) = IcebergReadTests.Open(table, IcebergReadTests.SelectorOf(table, @case));
        dataset.Dispose();
        return scan.Tasks.Any(t => t.EqualityDeletes.Count > 0);
    }

    [Theory]
    [MemberData(nameof(DeleteCases))]
    public void DeletesOfEveryKindAreApplied(string table, string @case)
    {
        (_, List<string> rows, List<string> expected) = IcebergReadTests.Read(table, @case, views: @case.Length % 2 == 0);
        Assert.Equal(IcebergReadTests.CaseOf(table, @case).GetProperty("rows").GetInt32(), rows.Count);
        Assert.Equal(expected, rows);
    }

    [Fact]
    public void TheCasesWithEqualityDeletesAreTheOnesWrittenSo()
    {
        string[] withEquality = [.. IcebergReadTests.WithDeletes.SelectMany(t => IcebergCorpus.Table(t).GetProperty("cases").EnumerateArray()
            .Select(c => (t, c.GetProperty("name").GetString()!))).Where(x => HasEqualityDeletes(x.t, x.Item2)).Select(x => $"{x.t}/{x.Item2}").Order()];
        Assert.All(withEquality, c => Assert.True(c.StartsWith("eqdel", StringComparison.Ordinal) || c.StartsWith("del_evolved_v2", StringComparison.Ordinal), c));
        Assert.Contains("del_evolved_v2/current", withEquality);
        Assert.Contains("eqdel_v2/current", withEquality);
    }

    [Fact]
    public void DeleteFilesMatchTheirDataFiles()
    {
        // v3: one vector per data file it deletes from, no position delete files.
        (TableScan v3, var d3) = IcebergReadTests.Open("del_mor_v3", Kaminari.Seseragi.Lakehouse.Iceberg.Scan.SnapshotSelector.Current);
        d3.Dispose();
        Assert.Contains(v3.Tasks, t => t.DeletionVector is not null);
        Assert.All(v3.Tasks, t => Assert.Empty(t.PositionDeletes));
        Assert.All(v3.Tasks.Where(t => t.DeletionVector is not null), t => Assert.Equal(t.File.FilePath, t.DeletionVector!.ReferencedDataFile));

        // v2: position delete files of a partition apply to that partition's files only, of both specs.
        (TableScan v2, var d2) = IcebergReadTests.Open("del_evolved_v2", Kaminari.Seseragi.Lakehouse.Iceberg.Scan.SnapshotSelector.Current);
        d2.Dispose();
        Assert.Equal([0, 1], v2.Tasks.Where(t => t.PositionDeletes.Count > 0).Select(t => t.File.SpecId).Distinct().Order());
        Assert.All(v2.Tasks, t => Assert.All(t.PositionDeletes, p => Assert.Equal((t.File.SpecId, t.File.Partition[0]), (p.SpecId, p.Partition[0]))));
        // Equality deletes under spec 0 apply to spec 0's files of their partition only.
        Assert.All(v2.Tasks.Where(t => t.EqualityDeletes.Count > 0), t => Assert.Equal(0, t.File.SpecId));
        Assert.All(v2.Tasks, t => Assert.All(t.EqualityDeletes, e => Assert.True(t.File.DataSequenceNumber < e.DataSequenceNumber)));
    }
}
