using Seseragi.Lakehouse.Tests.Iceberg;

namespace Polars.CSharp.Tests;

/// <summary>
/// Rows written into identity partitions land in their own partition's files when one batch holds several partitions:
/// integers, longs, dates and timestamps (whose keys are copied a column at a time when they have no nulls) and a
/// column with nulls (keyed row by row).
/// </summary>
public class IcebergPartitionedWriteTests
{
    private sealed record Row(long id, int? i, long l, DateOnly d, DateTime ts);

    private sealed record Read(long id, int? i, long l, DateOnly d, DateTime ts, string _file);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Each_file_holds_the_rows_of_one_partition(bool nulls)
    {
        using var dir = new TempDirectory("iceberg-partitioned-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(),
            [IcebergPartitionField.Identity("i"), IcebergPartitionField.Identity("l"), IcebergPartitionField.Identity("d"), IcebergPartitionField.Identity("ts")]);
        Row[] rows = [.. Enumerable.Range(0, 12).Select(n => new Row(n, nulls && n % 4 == 3 ? null : n % 3, 100 + n % 3,
            new DateOnly(2026, 1, 1 + n % 3), new DateTime(2026, 1, 1, n % 3, 0, 0)))];
        using (DataFrame frame = DataFrame.From(rows)) frame.WriteIceberg(table);

        using DataFrame read = DataFrame.ReadIceberg(table, includePathColumn: "_file");
        List<Read> back = [.. read.Rows<Read>()];
        Assert.Equal(rows.Select(r => r.id).Order(), back.Select(r => r.id).Order());
        // One partition per file, and every row's values as written.
        foreach (IGrouping<string, Read> file in back.GroupBy(r => r._file))
            Assert.Single(file.Select(r => (r.i, r.l, r.d, r.ts)).Distinct());
        Assert.All(back, r => Assert.Equal(rows[r.id], new Row(r.id, r.i, r.l, r.d, r.ts)));
        Assert.Equal(nulls ? 6 : 3, back.Select(r => r._file).Distinct().Count());
    }
}
