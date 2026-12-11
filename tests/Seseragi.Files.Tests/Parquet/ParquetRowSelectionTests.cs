using System.Text.Json;
using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// <see cref="ParquetReadOptions.Rows"/>, <see cref="ParquetReadOptions.RowIndexColumn"/> and
/// <see cref="ParquetReadOptions.MaxRows"/>: a selective read gives exactly the rows a full read holds at those
/// numbers, in every way of reading chunks, and passes over pages without reading them where their headers allow.
/// </summary>
public class ParquetRowSelectionTests
{
    private static string Pushdown(string name) => Path.Combine(AppContext.BaseDirectory, "TestData", "parquet-pushdown", name);

    private static readonly Lazy<JsonDocument> Values = new(() => JsonDocument.Parse(File.ReadAllBytes(Path.Combine(ParquetFixtures.Root, "values.json"))));

    public static TheoryData<string> CorpusFiles =>
    [
        .. Values.Value.RootElement.GetProperty("files").EnumerateObject().Select(p => p.Name),
        "pushdown:flat_v1_pages.parquet", "pushdown:flat_v2_pages.parquet", "pushdown:nested_v2_pages.parquet",
        "pushdown:indexed_v1.parquet", "pushdown:indexed_v2.parquet", "pushdown:idx_oi_bad.parquet",
    ];

    private static string PathOf(string name) =>
        name.StartsWith("pushdown:", StringComparison.Ordinal) ? Pushdown(name["pushdown:".Length..]) : ParquetFixtures.FullPath(name);

    /// <summary>Every row of a read, each column rendered (CanonicalRender), with the row index column first when asked.</summary>
    private static List<string[]> Rows(ParquetFile file, ParquetReadOptions options)
    {
        using var reader = file.OpenReader(options);
        List<string[]> rows = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                    rows.Add([.. Enumerable.Range(0, batch.ColumnCount).Select(c => CanonicalRender.Value(batch.Column(c), i))]);
            }
        }
        return rows;
    }

    /// <summary>A few random ranges over <paramref name="rows"/> rows, seeded by the file's name.</summary>
    private static RowRanges RandomSelection(string seed, long rows)
    {
        var random = new Random(StringComparer.Ordinal.GetHashCode(seed) & 0x7FFFFFFF);
        int n = random.Next(1, 5);
        var ranges = new (long, long)[n];
        for (int i = 0; i < n; i++)
        {
            long start = random.NextInt64(Math.Max(1, rows));
            ranges[i] = (start, random.NextInt64(1, Math.Max(2, Math.Min(rows - start, rows / 3 + 1)) + 1));
        }
        return RowRanges.Of(ranges).Intersect(RowRanges.All(rows));
    }

    [Theory]
    [MemberData(nameof(CorpusFiles))]
    public void SelectedRows_AreTheFullReadsRowsAtThoseNumbers(string name)
    {
        List<string[]> all;
        ParquetFile? file = null;
        try
        {
            file = ParquetFile.Open(PathOf(name));
            if (file.Metadata.RowCount > 200_000)
            {
                file.Dispose();
                return;
            }
            all = Rows(file, new ParquetReadOptions { MaxDegreeOfParallelism = 1 });
        }
        catch (Exception)
        {
            file?.Dispose();
            return; // refused files are covered by ParquetValueTests
        }
        using (file)
        {
            RowRanges selection = RandomSelection(name, all.Count);
            long[] numbers = [.. selection.SelectMany(r => Enumerable.Range(0, (int)r.Count).Select(i => r.Start + i))];
            foreach (var (reading, parallelism) in (ValueTuple<ChunkReading, int>[])[(ChunkReading.Stream, 1), (ChunkReading.Slice, 4), (ChunkReading.Fetch, 2)])
            {
                // The selection is drawn anew every run (string hashes are randomized per process): a failure names it.
                try
                {
                    List<string[]> read = Rows(file, new ParquetReadOptions
                    {
                        Rows = selection, RowIndexColumn = "__row", MaxDegreeOfParallelism = parallelism, Reading = reading, BatchSize = 37,
                    });
                    Assert.Equal(numbers.Length, read.Count);
                    for (int i = 0; i < numbers.Length; i++)
                    {
                        Assert.Equal([numbers[i].ToString(System.Globalization.CultureInfo.InvariantCulture), .. all[(int)numbers[i]]], read[i]);
                    }
                }
                catch (Exception e)
                {
                    throw new Xunit.Sdk.XunitException($"{name}, Rows = {selection}, {reading}, {parallelism} threads: {e.Message}", e);
                }
            }
        }
    }

    /// <summary>
    /// Rows selected in many short runs (a deletion vector's: every third row deleted, and one in ten more) are read as
    /// runs and masks: the full read's rows at those numbers, in every way of reading chunks, nested columns among them,
    /// in the batches reading by steps gives (each full but the last of its row group).
    /// </summary>
    [Theory]
    [MemberData(nameof(CorpusFiles))]
    public void ScatteredSelections_ReadAsRunsAndMasks_AreTheFullReadsRows(string name)
    {
        List<string[]> all;
        ParquetFile? file = null;
        try
        {
            file = ParquetFile.Open(PathOf(name));
            if (file.Metadata.RowCount is > 200_000 or < 3)
            {
                file.Dispose();
                return;
            }
            all = Rows(file, new ParquetReadOptions { MaxDegreeOfParallelism = 1 });
        }
        catch (Exception)
        {
            file?.Dispose();
            return; // refused files are covered by ParquetValueTests
        }
        using (file)
        {
            var random = new Random(name.Length);
            RowRanges selection = RowRanges.FromIndices([.. Enumerable.Range(0, all.Count).Where(i => i % 3 == 1 || random.Next(10) == 0).Select(i => (long)i)])
                .Complement(all.Count);
            long[] numbers = [.. selection.SelectMany(r => Enumerable.Range(0, (int)r.Count).Select(i => r.Start + i))];
            long[] groupEnds = [.. file.Metadata.RowGroups.Select(g => g.RowCount)];
            for (int g = 1; g < groupEnds.Length; g++) groupEnds[g] += groupEnds[g - 1];
            foreach (var (reading, parallelism) in (ValueTuple<ChunkReading, int>[])[(ChunkReading.Stream, 1), (ChunkReading.Slice, 4), (ChunkReading.Fetch, 2)])
            {
                using var reader = file.OpenReader(new ParquetReadOptions
                {
                    Rows = selection, RowIndexColumn = "__row", MaxDegreeOfParallelism = parallelism, Reading = reading, BatchSize = 37,
                });
                List<string[]> read = [];
                List<(int Length, int Group, long Last)> batches = [];
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    using (batch)
                    {
                        for (int i = 0; i < batch.Length; i++)
                            read.Add([.. Enumerable.Range(0, batch.ColumnCount).Select(c => CanonicalRender.Value(batch.Column(c), i))]);
                        long last = long.Parse(read[^1][0], System.Globalization.CultureInfo.InvariantCulture);
                        batches.Add((batch.Length, System.Array.FindIndex(groupEnds, end => last < end), last));
                    }
                }
                string context = $"{name}, {reading}, {parallelism} threads";
                if (file.Metadata.RowGroups.Any(g => g.RowCount >= 40)) Assert.True(reader.ScatteredUnits > 0, context);
                Assert.Equal(numbers.Length, read.Count);
                for (int i = 0; i < numbers.Length; i++)
                    Assert.Equal([numbers[i].ToString(System.Globalization.CultureInfo.InvariantCulture), .. all[(int)numbers[i]]], read[i]);
                // Batches never span row groups: within each, all but the last are full.
                for (int b = 0; b + 1 < batches.Count; b++)
                {
                    if (batches[b].Group == batches[b + 1].Group) Assert.True(batches[b].Length == 37, $"{context}: batch {b} holds {batches[b].Length} rows");
                }
            }
        }
    }

    /// <summary>
    /// Rows scattered within the first and last rows of each row group, none between: read as runs and masks, the pages
    /// wholly within the gap are still not read.
    /// </summary>
    [Theory]
    [InlineData("pushdown:nested_v2_pages.parquet")]
    [InlineData("pushdown:flat_v1_pages.parquet")]
    [InlineData("pushdown:flat_v2_pages.parquet")]
    public void PagesWhollyInAGapOfScatteredRows_AreNotRead(string name)
    {
        using var file = ParquetFile.OpenOnSource(PathOf(name));
        List<string[]> all = Rows(file, new ParquetReadOptions { MaxDegreeOfParallelism = 1 });
        long first = 0;
        List<long> chosen = [];
        foreach (ParquetRowGroup group in file.Metadata.RowGroups)
        {
            for (long r = 0; r < Math.Min(12, group.RowCount); r += 2) chosen.Add(first + r);
            for (long r = Math.Max(12, group.RowCount - 12); r < group.RowCount; r += 2) chosen.Add(first + r);
            first += group.RowCount;
        }
        RowRanges selection = RowRanges.FromIndices([.. chosen]);
        using var reader = file.OpenReader(new ParquetReadOptions { Rows = selection, MaxDegreeOfParallelism = 1, RowIndexColumn = "__row" });
        List<string[]> read = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                    read.Add([.. Enumerable.Range(0, batch.ColumnCount).Select(c => CanonicalRender.Value(batch.Column(c), i))]);
            }
        }
        Assert.Equal(chosen.Select(r => r.ToString(System.Globalization.CultureInfo.InvariantCulture)), read.Select(r => r[0]));
        foreach (string[] row in read) Assert.Equal(all[int.Parse(row[0], System.Globalization.CultureInfo.InvariantCulture)], row[1..]);
        Assert.Equal(file.Metadata.RowGroups.Count, reader.ScatteredUnits);
        Assert.True(reader.PagesSkipped > file.Metadata.RowGroups.Count, $"only {reader.PagesSkipped} pages skipped");
    }

    [Theory]
    [InlineData("pushdown:nested_v2_pages.parquet")]
    [InlineData("pushdown:flat_v1_pages.parquet")]
    [InlineData("pushdown:flat_v2_pages.parquet")]
    public void PagesWhollyBetweenSelectedRows_AreNotRead(string name)
    {
        using var file = ParquetFile.OpenOnSource(PathOf(name));
        List<string[]> all = Rows(file, new ParquetReadOptions { MaxDegreeOfParallelism = 1 });
        long rows = all.Count;
        // The last few rows of each row group: everything before them in the group is skipped.
        long first = 0;
        List<(long, long)> tails = [];
        foreach (ParquetRowGroup group in file.Metadata.RowGroups)
        {
            tails.Add((first + group.RowCount - 3, 3));
            first += group.RowCount;
        }
        RowRanges selection = RowRanges.Of([.. tails]);
        using var reader = file.OpenReader(new ParquetReadOptions { Rows = selection, MaxDegreeOfParallelism = 1, RowIndexColumn = "__row" });
        List<string[]> read = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                    read.Add([.. Enumerable.Range(0, batch.ColumnCount).Select(c => CanonicalRender.Value(batch.Column(c), i))]);
            }
        }
        Assert.Equal(selection.RowCount, read.Count);
        foreach (string[] row in read) Assert.Equal(all[int.Parse(row[0], System.Globalization.CultureInfo.InvariantCulture)], row[1..]);
        Assert.True(reader.PagesSkipped > file.Metadata.RowGroups.Count, $"only {reader.PagesSkipped} pages skipped");
        Assert.True(rows > 0);
    }

    [Fact]
    public void MaxRows_StopsInDeliveryOrder_AcrossSelectionsAndRowGroups()
    {
        using var file = ParquetFile.Open(ParquetFixtures.FullPath("matrix/pa_pages_rowgroups.parquet"));
        List<string[]> all = Rows(file, new ParquetReadOptions { MaxDegreeOfParallelism = 1, RowIndexColumn = "__row" });
        long total = all.Count;
        foreach (long max in (long[])[0, 1, 69, 70, 71, 150, total, total + 5])
        {
            List<string[]> read = Rows(file, new ParquetReadOptions { MaxRows = max, RowIndexColumn = "__row" });
            Assert.Equal(all.Take((int)Math.Min(max, total)), read);
        }
        // With a selection and the row groups in another order, the limit counts what is delivered.
        int groups = file.Metadata.RowGroups.Count;
        RowRanges evens = RowRanges.FromIndices([.. Enumerable.Range(0, (int)total).Where(i => i % 2 == 0).Select(i => (long)i)]);
        var options = new ParquetReadOptions { RowGroups = [groups - 1, 0], Rows = evens, MaxRows = 40, RowIndexColumn = "__row" };
        List<string[]> limited = Rows(file, options);
        long lastStart = file.Metadata.RowGroups.Take(groups - 1).Sum(g => g.RowCount);
        long[] expected = [.. Enumerable.Range((int)lastStart, (int)file.Metadata.RowGroups[^1].RowCount).Concat(Enumerable.Range(0, 70))
                              .Where(i => i % 2 == 0).Take(40).Select(i => (long)i)];
        Assert.Equal(expected, limited.Select(r => long.Parse(r[0], System.Globalization.CultureInfo.InvariantCulture)));
        Assert.All(limited, r => Assert.Equal(all[int.Parse(r[0], System.Globalization.CultureInfo.InvariantCulture)], r));
    }

    [Fact]
    public void RowGroupsWithoutSelectedRows_AreNotRead_AndAFilterCombines()
    {
        using var file = ParquetFile.Open(Pushdown("types.parquet"));
        // Rows 5..6 lie in row group 1 (4 rows per group); the filter keeps groups 0 and 2 only.
        using (var reader = file.OpenReader(new ParquetReadOptions { Rows = RowRanges.Of([(5, 2)]) }))
        {
            Assert.Equal([1], reader.RowGroupsRead);
            Assert.Equal(RowRanges.Of([(1, 2)]), reader.RowsRead[0]);
        }
        ScalarExpr notMiddle = ScalarExpr.NewBinary(BinaryOp.Or,
            ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("i8"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(-10))),
            ScalarExpr.NewBinary(BinaryOp.Gt, ScalarExpr.NewColumn("i8"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(0))));
        using (var reader = file.OpenReader(new ParquetReadOptions { Rows = RowRanges.Of([(2, 8)]), Filter = notMiddle }))
        {
            Assert.Equal([0, 2], reader.RowGroupsRead);
            Assert.Equal([RowRanges.Of([(2, 2)]), RowRanges.Of([(0, 2)])], reader.RowsRead);
        }
        using (var reader = file.OpenReader(new ParquetReadOptions { Rows = RowRanges.All(12) }))
        {
            Assert.Equal([null, null, null], reader.RowsRead); // whole row groups read as such
        }
    }

    [Theory]
    [InlineData("flat_v1_pages.parquet")]
    [InlineData("nested_v2_pages.parquet")]
    public void AScatteredSelection_GivesFullBatches(string name)
    {
        using var file = ParquetFile.Open(Pushdown(name));
        long rows = file.Metadata.RowCount;
        List<string[]> all = Rows(file, new ParquetReadOptions { MaxDegreeOfParallelism = 1 });
        RowRanges everyOther = RowRanges.FromIndices([.. Enumerable.Range(0, (int)rows).Where(i => i % 2 == 1).Select(i => (long)i)]);
        using var reader = file.OpenReader(new ParquetReadOptions { Rows = everyOther, BatchSize = 40, RowIndexColumn = "__row" });
        List<int> sizes = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                sizes.Add(batch.Length);
                for (int i = 0; i < batch.Length; i++)
                {
                    string[] row = [.. Enumerable.Range(0, batch.ColumnCount).Select(c => CanonicalRender.Value(batch.Column(c), i))];
                    Assert.Equal(all[int.Parse(row[0], System.Globalization.CultureInfo.InvariantCulture)], row[1..]);
                }
            }
        }
        // Batches never span row groups: within each, all but the last batch are full.
        int perGroup = (int)file.Metadata.RowGroups[0].RowCount / 2;
        Assert.Equal(everyOther.RowCount, sizes.Sum());
        Assert.True(sizes.Count(n => n == 40) >= sizes.Count - file.Metadata.RowGroups.Count, $"batch sizes {string.Join(",", sizes)}");
        Assert.True(perGroup > 40);
    }

    /// <summary>The row index is the first column (as Polars puts it), whether rows are filtered or not.</summary>
    [Fact]
    public void TheRowIndex_IsTheFirstColumn()
    {
        using var file = ParquetFile.Open(Pushdown("indexed_v1.parquet"));
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("key"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(5)));
        foreach (bool filterRows in (bool[])[false, true])
        {
            using var reader = file.OpenReader(new ParquetReadOptions { RowIndexColumn = "n", Filter = filterRows ? filter : null, FilterRows = filterRows });
            string[] names = [.. reader.Schema.FieldsList.Select(f => f.Name)];
            Assert.Equal(["n", .. file.Schema.FieldsList.Select(f => f.Name)], names);
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    Assert.Equal(names, batch.Schema.FieldsList.Select(f => f.Name));
                    var n = (Int64Array)batch.Column(0);
                    var key = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("key"));
                    for (int i = 0; i < batch.Length; i++) Assert.Equal(n.GetValue(i), key.GetValue(i));
                }
            }
        }
    }

    [Fact]
    public void TheRowIndexAlone_CanBeRead()
    {
        using var file = ParquetFile.Open(Pushdown("types.parquet"));
        List<string[]> rows = Rows(file, new ParquetReadOptions { Columns = [], RowIndexColumn = "n", Rows = RowRanges.Of([(3, 3)]) });
        Assert.Equal([["3"], ["4"], ["5"]], rows);
    }

    [Fact]
    public void BadSelections_AreRefused()
    {
        using var file = ParquetFile.Open(Pushdown("types.parquet"));
        Assert.Throws<ArgumentOutOfRangeException>(() => file.OpenReader(new ParquetReadOptions { Rows = RowRanges.Of([(10, 3)]) }));
        Assert.Throws<ArgumentException>(() => file.OpenReader(new ParquetReadOptions { RowIndexColumn = "i8" }));
        Assert.Throws<ArgumentException>(() => file.OpenReader(new ParquetReadOptions { RowIndexColumn = "" }));
        Assert.Throws<ArgumentOutOfRangeException>(() => file.OpenReader(new ParquetReadOptions { MaxRows = -1 }));
        using var empty = file.OpenReader(new ParquetReadOptions { MaxRows = 0 });
        Assert.Empty(empty.ReadBatches());
        Assert.Empty(empty.RowGroupsRead);
    }
}
