using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Xunit;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests;

/// <summary>Avro datasets: files read as one table in units of whole blocks, rows selected, numbered, filtered, matched by id.</summary>
public sealed class AvroDatasetTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("seseragi-avro-dataset-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private string Write(string name, RecordBatch batch, AvroWriteOptions? options = null)
    {
        string path = Path.Combine(_root, name);
        using (batch)
        {
            using var writer = AvroWriter.Create(path, batch.Schema, options);
            writer.Write(batch);
            writer.Complete();
        }
        return path;
    }

    private static List<string> Single(string path)
    {
        using var reader = AvroReader.Open(path);
        return ArrowRender.Rows(reader.ReadBatches());
    }

    private static List<string> Rows(AvroDatasetReader reader) => ArrowRender.Rows(reader.ReadBatches());

    /// <summary>Row <paramref name="i"/>'s s as rendered.</summary>
    private static string S(long i) => i % 5 == 0 ? "null" : $"\"s{i}\"";

    /// <summary>Rows 0..n-1: id (long), s (string, null every 5th).</summary>
    private static RecordBatch Numbers(int from, int n) => Batch(
        ("id", Fixed(Int64Type.Default, [.. Enumerable.Range(from, n).Select(i => (long?)i)]), false),
        ("s", Strings([.. Enumerable.Range(from, n).Select(i => i % 5 == 0 ? null : $"s{i}")]), true));

    [Theory]
    [InlineData(1, 1 << 20)]
    [InlineData(4, 1 << 20)]
    [InlineData(1, 100)]
    [InlineData(8, 100)]
    public void Files_ReadAsTheirConcatenation_WhateverTheUnitsAndThreads(int threads, int unitBytes)
    {
        // Small blocks: units of a few whole blocks each (a block larger than a unit makes one of its own).
        string a = Write("a.avro", AvroWriteTests.Wide(0, 500), new() { BlockSize = 256 });
        string b = Write("b.avro", AvroWriteTests.Wide(500, 300), new() { BlockSize = 256, Compression = new DeflateCompression() });
        string c = Write("c.avro", AvroWriteTests.Wide(800, 1), new() { Compression = new ZstandardCompression() });
        using var dataset = AvroDataset.Open([a, b, c]);
        using var reader = dataset.OpenReader(new() { MaxDegreeOfParallelism = threads, UnitBytes = unitBytes, BatchSize = 77 });
        Assert.Equal([.. Single(a), .. Single(b), .. Single(c)], Rows(reader));
        Assert.All(reader.ReadBatches(), batch => Assert.InRange(batch.Length, 1, 77));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(6)]
    public void Rows_SelectRecordsByNumber_AndTheFileRowIndexKeepsTheirNumbers(int threads)
    {
        string a = Write("a.avro", Numbers(0, 1000), new() { BlockSize = 64 });
        RowRanges keep = RowRanges.Of([(3, 10), (200, 1), (450, 50), (999, 5)]);
        using var dataset = AvroDataset.Open([new AvroDatasetFile(a, Rows: keep)], new AvroDatasetOptions { FileRowIndexColumn = "_pos" });
        using var reader = dataset.OpenReader(new() { MaxDegreeOfParallelism = threads, UnitBytes = 50 });
        long[] expected = [.. keep.SelectMany(r => Enumerable.Range((int)r.Start, (int)r.Count)).Where(i => i < 1000).Select(i => (long)i)];
        List<string> rows = Rows(reader);
        Assert.Equal(expected.Length, rows.Count);
        Assert.Equal([.. expected.Select(i => $"{i} | {S(i)} | {i}")], rows);
    }

    [Fact]
    public void TheRowIndex_NumbersRowsAcrossFiles_FilesLeftOutCounted()
    {
        string a = Write("a.avro", Numbers(0, 300), new() { BlockSize = 64 });
        string b = Write("b.avro", Numbers(300, 200), new() { BlockSize = 64 });
        using var dataset = AvroDataset.Open([new AvroDatasetFile(a), new AvroDatasetFile(b)]);
        using var reader = dataset.OpenReader(new() { RowIndexColumn = "_row", UnitBytes = 40, MaxDegreeOfParallelism = 3 });
        Assert.Equal([.. Enumerable.Range(0, 500).Select(i => $"{i} | {i} | {S(i)}")], Rows(reader));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void TheRowIndex_CountsTheRowsOfFilesAPartitionFilterLeavesOut(int threads)
    {
        // Three files under p=0, p=1, p=2; the filter keeps p = 1 only: the row index still counts the others' rows.
        for (int p = 0; p < 3; p++)
        {
            Directory.CreateDirectory(Path.Combine(_root, "hive", $"p={p}"));
            Write(Path.Combine("hive", $"p={p}", "f.avro"), Numbers(p * 100, 100), new() { BlockSize = 64 });
        }
        using var dataset = AvroDataset.Open(Path.Combine(_root, "hive"), new AvroDatasetOptions { Partitioning = HivePartitioning.On });
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewColumn("p"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1)));
        using var reader = dataset.OpenReader(new() { Filter = filter, FilterRows = true, RowIndexColumn = "_row", Columns = ["id"], MaxDegreeOfParallelism = threads, UnitBytes = 64 });
        Assert.Equal([false, true, false], reader.FilesRead);
        Assert.Equal([.. Enumerable.Range(100, 100).Select(i => $"{i} | {i}")], Rows(reader));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void EachFileIsFilteredByItsOwnFilter_ItsPartitionValuesInPlace(int threads)
    {
        // "p = 1 OR id < 5" is "true" for p=1's file, "id < 5" for p=0's and p=2's: files of one schema, plans of their own.
        for (int p = 0; p < 3; p++)
        {
            Directory.CreateDirectory(Path.Combine(_root, "own", $"p={p}"));
            Write(Path.Combine("own", $"p={p}", "f.avro"), Numbers(p * 100 - (p == 2 ? 200 : 0), 100), new() { BlockSize = 64 });
        }
        using var dataset = AvroDataset.Open(Path.Combine(_root, "own"), new AvroDatasetOptions { Partitioning = HivePartitioning.On });
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Or,
            ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewColumn("p"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1))),
            ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(5))));
        using var reader = dataset.OpenReader(new() { Filter = filter, FilterRows = true, Columns = ["id", "p"], MaxDegreeOfParallelism = threads, UnitBytes = 64 });
        // p=0: ids 0..99 (0..4 kept); p=1: ids 100..199 (all kept); p=2: ids 0..99 again (0..4 kept).
        List<string> expected = [.. Enumerable.Range(0, 5).Select(i => $"{i} | 0"), .. Enumerable.Range(100, 100).Select(i => $"{i} | 1"), .. Enumerable.Range(0, 5).Select(i => $"{i} | 2")];
        Assert.Equal(expected, Rows(reader));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void FilterRows_KeepsTheRowsTheFilterKeeps_ExactlyOrAfter(int threads)
    {
        string a = Write("a.avro", Numbers(0, 400), new() { BlockSize = 64 });
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(37)));
        using var dataset = AvroDataset.Open(a);
        using var reader = dataset.OpenReader(new() { Filter = filter, FilterRows = true, Columns = ["s"], MaxDegreeOfParallelism = threads, UnitBytes = 64 });
        Assert.True(reader.FiltersExactly);
        Assert.Equal([.. Enumerable.Range(0, 37).Select(i => S(i))], Rows(reader));
        using var limited = dataset.OpenReader(new() { MaxRows = 5, MaxDegreeOfParallelism = threads, UnitBytes = 64 });
        Assert.Equal(5, Rows(limited).Count);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ASingleFileReader_FiltersAndNumbersRows_TheLimitCountingRowsDelivered(int threads)
    {
        string a = Write("a.avro", Numbers(0, 1000), new() { BlockSize = 64 });
        // id % 7 == 3, as "id >= 3 AND id < 700" and a column the batches leave out (id) read for the filter.
        ScalarExpr id = ScalarExpr.NewColumn("id");
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.And,
            ScalarExpr.NewBinary(BinaryOp.GtEq, id, ScalarExpr.NewLiteral(LiteralValue.NewInt64(3))),
            ScalarExpr.NewBinary(BinaryOp.Lt, id, ScalarExpr.NewLiteral(LiteralValue.NewInt64(700))));
        using var reader = AvroReader.Open(a, new AvroReadOptions
        {
            Columns = ["s"], Filter = filter, FilterRows = true, RowIndexColumn = "_row", MaxRows = 500, BatchSize = 64, MaxDegreeOfParallelism = threads,
        });
        Assert.True(reader.FiltersExactly);
        Assert.Equal(["_row", "s"], reader.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal([.. Enumerable.Range(3, 500).Select(i => $"{i} | {S(i)}")], ArrowRender.Rows(reader.ReadBatches()));

        using var unfiltered = AvroReader.Open(a, new AvroReadOptions { RowIndexColumn = "n", MaxRows = 3 });
        Assert.Equal([.. Enumerable.Range(0, 3).Select(i => $"{i} | {i} | {S(i)}")], ArrowRender.Rows(unfiltered.ReadBatches()));
        using var plain = AvroReader.Open(a, new AvroReadOptions { Filter = filter });
        Assert.False(plain.FiltersExactly); // without FilterRows the filter does nothing
        Assert.Equal(1000, ArrowRender.Rows(plain.ReadBatches()).Count);
    }

    [Fact]
    public void ByFieldId_FilesMatchTheSchemaByTheirIds_AndFilesWithoutIdsByTheNameMapping()
    {
        // A file with ids under other names, and a file without ids (its names in the mapping).
        Schema withIds = new([Id(new Field("old_id", Int64Type.Default, false), 1), Id(new Field("old_s", StringType.Default, true), 2)], null);
        RecordBatch numbered = Numbers(0, 3);
        string a = Write("a.avro", new RecordBatch(withIds, [numbered.Column(0), numbered.Column(1)], 3));
        string b = Write("b.avro", Numbers(3, 2));
        Schema table = new([Id(new Field("id", Int64Type.Default, true), 1), Id(new Field("name", StringType.Default, true), 2)], null);
        var mapping = new NameMapping([new MappedField(1, ["id"]), new MappedField(2, ["s", "name"])]);
        using var dataset = AvroDataset.Open([a, b], new AvroDatasetOptions { Schema = table, FieldMatching = AvroFieldMatching.ByFieldId, NameMapping = mapping });
        using var reader = dataset.OpenReader();
        Assert.Equal(["id", "name"], reader.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal([.. Enumerable.Range(0, 5).Select(i => $"{i} | {S(i)}")], Rows(reader));

        using var unmapped = AvroDataset.Open([b], new AvroDatasetOptions { Schema = table, FieldMatching = AvroFieldMatching.ByFieldId });
        using var refusing = unmapped.OpenReader();
        var error = Assert.Throws<AvroFormatException>(() => Rows(refusing));
        Assert.Contains("no field ids", error.Message);
        Assert.Contains(b, error.Message);

        static Field Id(Field field, int id) => new(field.Name, field.DataType, field.IsNullable, [new(ArrowFieldIds.MetadataKey, id.ToString(System.Globalization.CultureInfo.InvariantCulture))]);
    }

    [Theory]
    [InlineData("list view")]
    [InlineData("large list view")]
    public void ByFieldId_StructFieldsUnderAListView_AreMatchedById_NotByName(string layout)
    {
        // A file's list element struct: "A" of id 99 (the schema's "A" has id 9) and "x" of id 9.
        StructType item = new([Id(new Field("A", Int32Type.Default, true), 99), Id(new Field("x", Int32Type.Default, true), 9)]);
        var listType = new ListType(Id(new Field("element", item, true), 13));
        var values = new StructArray(item, 2, [new Int32Array.Builder().Append(1).Append(2).Build(), new Int32Array.Builder().Append(10).Append(20).Build()],
            ArrowBuffer.Empty, 0);
        var items = new ListArray(listType, 1, new ArrowBuffer.Builder<int>().Append(0).Append(2).Build(), values, ArrowBuffer.Empty, 0);
        Field file = Id(new Field("items", listType, true), 8);
        string a = Write("a.avro", new RecordBatch(new Schema([file], null), [items], 1));
        Field element = Id(new Field("element", new StructType([Id(new Field("A", Int32Type.Default, true), 9)]), true), 13);
        IArrowType type = layout == "list view" ? new ListViewType(element) : new LargeListViewType(element);
        using var dataset = AvroDataset.Open(a, new AvroDatasetOptions { Schema = new Schema([Id(new Field("items", type, true), 8)], null), FieldMatching = AvroFieldMatching.ByFieldId });
        using var reader = dataset.OpenReader();
        // The values of id 9, under the schema's name.
        Assert.Equal(["[{A: 10}, {A: 20}]"], Rows(reader));

        static Field Id(Field field, int id) => new(field.Name, field.DataType, field.IsNullable, [new(ArrowFieldIds.MetadataKey, id.ToString(System.Globalization.CultureInfo.InvariantCulture))]);
    }

    [Fact]
    public void ADatasetWritten_HivePartitionedAndCutByRows_ReadsBackItsRows()
    {
        string root = Path.Combine(_root, "written");
        RecordBatch rows = Batch(
            ("id", Fixed(Int64Type.Default, [.. Enumerable.Range(0, 1000).Select(i => (long?)i)]), false),
            ("k", Strings([.. Enumerable.Range(0, 1000).Select(i => $"k{i % 3}")]), false),
            ("s", Strings([.. Enumerable.Range(0, 1000).Select(i => i % 5 == 0 ? null : $"s{i}")]), true));
        DatasetWriteResult<DatasetWrittenFile> result;
        using (rows)
        {
            result = AvroDatasetWriter.Write(root, rows.Schema, [rows],
                new AvroDatasetWriteOptions { PartitionBy = ["k"], MaxRowsPerFile = 150, Writer = new AvroWriteOptions { Compression = new SnappyCompression(), BlockSize = 512 } });
        }
        Assert.All(result.Files, f => Assert.EndsWith(".avro", f.Path));
        Assert.Equal(1000, result.Files.Sum(f => f.Rows));
        Assert.True(result.Files.Count >= 9); // three partitions of 333-334 rows, at most 150 rows a file
        using var dataset = AvroDataset.Open(root);
        Assert.Equal(["id", "s", "k"], dataset.Schema.FieldsList.Select(f => f.Name));
        using var reader = dataset.OpenReader(new() { MaxDegreeOfParallelism = 4, UnitBytes = 256 });
        List<string> read = [.. Rows(reader).Order(StringComparer.Ordinal)];
        Assert.Equal([.. Enumerable.Range(0, 1000).Select(i => $"{i} | {S(i)} | \"k{i % 3}\"").Order(StringComparer.Ordinal)], read);
    }

    private sealed record Reading(long Id, string Site, double? Value);

    [Fact]
    public void TypedRows_WrittenAndReadBack_FilteredByWhere()
    {
        string root = Path.Combine(_root, "typed");
        Reading[] rows = [.. Enumerable.Range(0, 500).Select(i => new Reading(i, i % 2 == 0 ? "north" : "south", i % 7 == 0 ? null : i / 4.0))];
        DatasetWriteResult<DatasetWrittenFile> result = AvroDatasetWriter.WriteRows(root, rows, new AvroDatasetWriteOptions { PartitionBy = ["Site"] });
        Assert.Equal(500, result.Files.Sum(f => f.Rows));
        List<Reading> north = AvroDataset.ReadList<Reading>(root, r => r.Site == "north" && r.Id < 100);
        Assert.Equal([.. rows.Where(r => r.Site == "north" && r.Id < 100)], [.. north.OrderBy(r => r.Id)]);
        // One thread per processor (-1) turns batches into rows side by side too.
        List<Reading> all = AvroDataset.ReadList<Reading>(root, readOptions: new AvroReadOptions { MaxDegreeOfParallelism = -1 });
        Assert.Equal([.. rows], [.. all.OrderBy(r => r.Id)]);
    }

    [Fact]
    public void ADamagedFile_FailsNamingIt_AfterTheRowsOfTheFilesBefore()
    {
        string a = Write("a.avro", Numbers(0, 10));
        string b = Write("b.avro", Numbers(10, 100), new() { BlockSize = 64 });
        byte[] bytes = File.ReadAllBytes(b);
        bytes[^5] ^= 0xFF; // the last sync marker
        File.WriteAllBytes(b, bytes);
        using var dataset = AvroDataset.Open([a, b]);
        using var reader = dataset.OpenReader(new() { UnitBytes = 64 });
        List<string> read = [];
        var error = Assert.Throws<AvroFormatException>(() =>
        {
            foreach (RecordBatch batch in reader.ReadBatches()) read.AddRange(ArrowRender.Rows(batch));
        });
        Assert.Contains(b, error.Message);
        Assert.Contains("sync marker", error.Message);
        Assert.True(read.Count >= 10);
    }

    /// <summary>
    /// A dataset's columns have names of their own: a first file with two columns of one name (an Arrow IPC file can hold
    /// them, an Avro file cannot) is refused naming the file and the column (one check the formats share); every column
    /// of a dataset is nullable.
    /// </summary>
    [Fact]
    public void Columns_sharing_a_name_are_refused_and_every_column_is_nullable()
    {
        string ipc = Path.Combine(_root, "twice.arrow");
        var twice = new Schema([new Field("id", Int64Type.Default, false), new Field("id", Int64Type.Default, false)], null);
        using (var batch = new RecordBatch(twice, [Fixed(Int64Type.Default, [(long?)1]), Fixed(Int64Type.Default, [(long?)2])], 1))
            Kaminari.Seseragi.Files.Ipc.IpcWriter.Write(ipc, twice, [batch]);
        Assert.Contains($"{ipc}: column 'id' appears 2 times: a dataset's columns have names of their own (read the file with IpcFile instead).",
            Assert.Throws<Kaminari.Seseragi.Files.Ipc.IpcFormatException>(() => Kaminari.Seseragi.Files.Ipc.IpcDataset.Open(ipc)).Message);
        using AvroDataset dataset = AvroDataset.Open(Write("a.avro", Numbers(0, 3)));
        Assert.All(dataset.Schema.FieldsList, f => Assert.True(f.IsNullable));
    }
}
