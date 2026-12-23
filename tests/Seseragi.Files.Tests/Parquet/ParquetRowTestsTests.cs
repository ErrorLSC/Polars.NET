using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Tests of rows handed to a reader beside its filter (<see cref="ParquetReadOptions.RowTests"/>): the rows delivered are those
/// the filter and the tests keep, in every way of reading; a test is asked only of columns that are the file's own, as it
/// names them; one that no longer asks costs nothing; and what it leaves out is not counted as read.
/// </summary>
public sealed class ParquetRowTestsTests : IDisposable
{
    private const int Rows = 10_000;

    private readonly string _directory = Directory.CreateTempSubdirectory("seseragi-row-tests-").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    /// <summary>Keeps the rows whose values (whole numbers, null for a null) <paramref name="keeps"/> says yes to; counts what it is asked.</summary>
    private sealed class Chosen(string[] columns, IArrowType[] types, Func<long?[], bool> keeps) : IRowTest
    {
        public long Asked;
        public int Calls;

        /// <summary>After how many calls it no longer asks.</summary>
        public int OffAfter { get; init; } = int.MaxValue;

        public IReadOnlyList<string> Columns => columns;

        public IReadOnlyList<IArrowType> Types => types;

        public bool Asks => Volatile.Read(ref Calls) < OffAfter;

        public void Keep(ReadOnlySpan<IArrowArray> arrays, int length, Span<ulong> keep)
        {
            Interlocked.Increment(ref Calls);
            // The bits past the last row are clear, as the contract says.
            Assert.True((length & 63) == 0 || keep[length >> 6] >> (length & 63) == 0, "bits past the last row");
            var key = new long?[arrays.Length];
            for (int i = 0; i < length; i++)
            {
                if ((keep[i >> 6] >> (i & 63) & 1) == 0) continue;
                Interlocked.Increment(ref Asked);
                for (int c = 0; c < arrays.Length; c++)
                {
                    Assert.True(arrays[c].Length >= length);
                    key[c] = arrays[c] switch
                    {
                        Int64Array a => a.GetValue(i),
                        Int32Array a => a.GetValue(i),
                        _ => throw new InvalidOperationException($"asked of a {arrays[c].Data.DataType.Name} column"),
                    };
                }
                if (!keeps(key)) keep[i >> 6] &= ~(1UL << (i & 63));
            }
        }
    }

    private static long? KeyOf(long id) => id % 13 == 0 ? null : id * 7919 % 1000;

    private static readonly Schema s_schema = new([new Field("id", Int64Type.Default, false), new Field("k", Int64Type.Default, true),
        new Field("g", Int32Type.Default, false), new Field("s", StringType.Default, true)], null);

    private static RecordBatch Batch(long first, int rows, Func<long, long?>? keyOf = null)
    {
        var ids = new Int64Array.Builder();
        var keys = new Int64Array.Builder();
        var groups = new Int32Array.Builder();
        var strings = new StringArray.Builder();
        for (long id = first; id < first + rows; id++)
        {
            ids.Append(id);
            if ((keyOf ?? KeyOf)(id) is { } key) keys.Append(key); else keys.AppendNull();
            groups.Append((int)(id % 10));
            if (id % 7 == 0) strings.AppendNull(); else strings.Append($"row {id} with a text longer than twelve bytes");
        }
        return new RecordBatch(s_schema, [ids.Build(), keys.Build(), groups.Build(), strings.Build()], rows);
    }

    private string Write(string name, bool pageIndex, long first = 0, int rows = Rows)
    {
        string path = Path.Combine(_directory, name);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        using ParquetWriter writer = ParquetWriter.Create(path, s_schema, new ParquetWriteOptions { RowGroupRows = 2000, DataPageRows = 300, PageIndex = pageIndex });
        using RecordBatch batch = Batch(first, rows);
        writer.Write(batch);
        writer.Complete();
        return path;
    }

    private sealed record Delivery(List<long> Ids, int Dense, int Sparse, int Masked, long Kept);

    private static Delivery Read(string path, ParquetReadOptions options)
    {
        using ParquetFile file = ParquetFile.Open(path);
        using ParquetReader reader = file.OpenReader(options);
        List<long> ids = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var column = (Int64Array)batch.Column("id");
                for (int i = 0; i < batch.Length; i++) ids.Add(column.GetValue(i)!.Value);
                // The other columns hold the rows of those ids.
                if (batch.Schema.GetFieldIndex("k") >= 0)
                {
                    var keys = (Int64Array)batch.Column("k");
                    for (int i = 0; i < batch.Length; i++) Assert.Equal(KeyOf(column.GetValue(i)!.Value), keys.GetValue(i));
                }
                if (batch.Schema.GetFieldIndex("s") >= 0)
                {
                    IArrowArray strings = batch.Column("s");
                    for (int i = 0; i < batch.Length; i++) Assert.Equal(column.GetValue(i)!.Value % 7 == 0, strings.IsNull(i));
                }
            }
        }
        return new Delivery(ids, reader.DenseUnits, reader.SparseUnits, reader.MaskedUnits, reader.RowsKept);
    }

    private static IEnumerable<long> Ids(long first = 0, int rows = Rows) => Enumerable.Range(0, rows).Select(i => first + i);

    /// <summary>
    /// With rows selected (few runs, and many: a deletion vector's), the rows numbered, a nested column selected, chunks fetched, and a
    /// string column that the filter reads as a dictionary and a test as values: the rows are those selected that filter and test keep.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ATest_GoesWithRowsSelected_RowNumbers_NestedColumns_AndFetchedChunks(bool pageIndex)
    {
        // A file with a list beside the columns, and strings of few values (a dictionary).
        Schema schema = new([.. s_schema.FieldsList, new Field("tag", StringType.Default, true), new Field("list", new ListType(Int64Type.Default), true)], null);
        string path = Path.Combine(_directory, $"more-{pageIndex}.parquet");
        using (ParquetWriter writer = ParquetWriter.Create(path, schema, new ParquetWriteOptions { RowGroupRows = 2000, DataPageRows = 300, PageIndex = pageIndex }))
        {
            using RecordBatch plain = Batch(0, Rows);
            var tags = new StringArray.Builder();
            var lists = new ListArray.Builder(Int64Type.Default);
            var items = (Int64Array.Builder)lists.ValueBuilder;
            for (long id = 0; id < Rows; id++)
            {
                if (id % 17 == 0) tags.AppendNull(); else tags.Append($"tag {id % 5}");
                if (id % 9 == 0) lists.AppendNull();
                else
                {
                    lists.Append();
                    for (long k = id % 3; k >= 0; k--) items.Append(id + k);
                }
            }
            using RecordBatch batch = new(schema, [.. Enumerable.Range(0, plain.ColumnCount).Select(plain.Column), tags.Build(), lists.Build()], Rows);
            writer.Write(batch);
            writer.Complete();
        }
        Kaminari.Sazanami.Rows.RowRanges few = Kaminari.Sazanami.Rows.RowRanges.Of([(1500L, 3000L), (7000L, 1L), (9000L, 1000L)]);
        Kaminari.Sazanami.Rows.RowRanges many = Kaminari.Sazanami.Rows.RowRanges.Of([.. Enumerable.Range(0, Rows / 5).Select(static i => (i * 5L + 1, 3L))]); // each fifth row and the one after it gone
        ScalarExpr tagged = ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewColumn("tag"), ScalarExpr.NewLiteral(LiteralValue.NewString("tag 2")));
        foreach (LateMaterialization mode in Enum.GetValues<LateMaterialization>())
        {
            foreach (var (name, selection, selected) in ((string, Kaminari.Sazanami.Rows.RowRanges?, Func<long, bool>)[])[("all rows", null, static _ => true), ("few runs", few, static id => id is >= 1500 and < 4500 or 7000 or >= 9000), ("many runs", many, static id => id % 5 is >= 1 and <= 3)])
            {
                foreach (ChunkReading reading in Enum.GetValues<ChunkReading>())
                {
                    foreach (string[]? columns in (string[]?[])[null, ["id", "list"], ["id", "tag"]])
                    {
                        string where = $"{mode}, {name}, {reading}, columns {(columns is null ? "all" : string.Join(",", columns))}";
                        ParquetReadOptions options = new() { FilterRows = true, LateMaterialization = mode, Rows = selection, Reading = reading, Columns = columns, RowIndexColumn = "number", MaxDegreeOfParallelism = 2 };
                        Chosen test = new(["k"], [Int64Type.Default], static k => k[0] is { } key && key % 10 < 3);
                        // A test of the strings themselves, beside a filter that takes their dictionary.
                        Texts texts = new("tag", static t => t != "tag 4");
                        foreach (bool filtered in (bool[])[false, true])
                        {
                            Func<long, bool> kept = id => selected(id) && KeyOf(id) is { } key && key % 10 < 3 && (!filtered || id % 17 != 0 && id % 5 == 2);
                            List<long> ids = [], numbers = [];
                            using ParquetFile file = ParquetFile.Open(path);
                            using ParquetReader reader = file.OpenReader(options with { Filter = filtered ? tagged : null, RowTests = filtered ? [test, texts] : [test] });
                            foreach (RecordBatch batch in reader.ReadBatches())
                            {
                                using (batch)
                                {
                                    var id = (Int64Array)batch.Column("id");
                                    var number = (Int64Array)batch.Column("number");
                                    for (int i = 0; i < batch.Length; i++)
                                    {
                                        ids.Add(id.GetValue(i)!.Value);
                                        numbers.Add(number.GetValue(i)!.Value);
                                    }
                                    if (batch.Schema.GetFieldIndex("list") >= 0)
                                    {
                                        var list = (ListArray)batch.Column("list");
                                        var values = (Int64Array)list.Values;
                                        for (int i = 0; i < batch.Length; i++)
                                        {
                                            long row = id.GetValue(i)!.Value;
                                            Assert.True(list.IsNull(i) == (row % 9 == 0), where);
                                            if (!list.IsNull(i)) Assert.True(Enumerable.Range(0, (int)(row % 3) + 1).Select(k => row + row % 3 - k).SequenceEqual(Enumerable.Range(list.ValueOffsets[i], list.GetValueLength(i)).Select(v => values.GetValue(v)!.Value)), where);
                                        }
                                    }
                                }
                            }
                            Assert.True(Ids().Where(kept).SequenceEqual(ids), $"{where}, filtered {filtered}: {ids.Count} rows");
                            Assert.True(ids.SequenceEqual(numbers), where); // a row's number is its id here
                        }
                    }
                }
            }
        }
    }

    /// <summary>Keeps the rows whose string <paramref name="keeps"/> says yes to (a null: no).</summary>
    private sealed class Texts(string column, Func<string, bool> keeps) : IRowTest
    {
        public IReadOnlyList<string> Columns => [column];

        public IReadOnlyList<IArrowType> Types => [StringViewType.Default];

        public bool Asks => true;

        public void Keep(ReadOnlySpan<IArrowArray> arrays, int length, Span<ulong> keep)
        {
            var strings = (StringViewArray)arrays[0]; // the values, never their dictionary
            for (int i = 0; i < length; i++)
            {
                if ((keep[i >> 6] >> (i & 63) & 1) != 0 && (strings.IsNull(i) || !keeps(strings.GetString(i)))) keep[i >> 6] &= ~(1UL << (i & 63));
            }
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ATest_LeavesOutItsRows_InEveryWayOfReading(bool pageIndex)
    {
        string path = Write($"modes-{pageIndex}.parquet", pageIndex);
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(2500)));
        foreach (LateMaterialization mode in Enum.GetValues<LateMaterialization>())
        {
            foreach (int threads in (int[])[1, 4])
            {
                foreach (string[]? columns in (string[]?[])[null, ["id", "s"], ["s", "k", "id"], ["id"]])
                {
                    foreach (int batchSize in (int[])[65_536, 700])
                    {
                        string where = $"{mode}, {threads} threads, columns {(columns is null ? "all" : string.Join(",", columns))}, batches of {batchSize}";
                        ParquetReadOptions options = new() { FilterRows = true, LateMaterialization = mode, MaxDegreeOfParallelism = threads, Columns = columns, BatchSize = batchSize };

                        // One test, of a column with nulls: a null is a value as any other to it.
                        Chosen one = new(["k"], [Int64Type.Default], static k => k[0] is { } key && key % 10 == 3);
                        Delivery tested = Read(path, options with { RowTests = [one] });
                        Assert.True(Ids().Where(static id => KeyOf(id) is { } key && key % 10 == 3).SequenceEqual(tested.Ids), where);
                        Assert.Equal(Rows, one.Asked);
                        Assert.Equal(tested.Ids.Count, tested.Kept);

                        // Beside a filter: asked only of the rows the filter keeps.
                        Chosen beside = new(["k"], [Int64Type.Default], static k => k[0] is null);
                        Delivery both = Read(path, options with { Filter = filter, RowTests = [beside] });
                        Assert.True(Ids().Where(static id => id >= 2500 && KeyOf(id) is null).SequenceEqual(both.Ids), where);
                        Assert.Equal(Rows - 2500, beside.Asked);

                        // Two tests, one of two columns: each asked of what the one before left.
                        Chosen first = new(["g", "k"], [Int32Type.Default, Int64Type.Default], static k => k[0] < 5 && k[1] is not null), second = new(["id"], [Int64Type.Default], static k => k[0] % 3 == 0);
                        Delivery two = Read(path, options with { RowTests = [first, second] });
                        Assert.True(Ids().Where(static id => id % 10 < 5 && KeyOf(id) is not null && id % 3 == 0).SequenceEqual(two.Ids), where);
                        Assert.Equal(Ids().LongCount(static id => id % 10 < 5 && KeyOf(id) is not null), second.Asked);

                        // No row kept at all.
                        Assert.Empty(Read(path, options with { RowTests = [new Chosen(["k"], [Int64Type.Default], static _ => false)] }).Ids);
                    }
                }
            }
        }
    }

    [Fact]
    public void ATestThatNoLongerAsks_IsNotAsked_AndItsRowGroupsAreReadAsWithoutIt()
    {
        string path = Write("off.parquet", pageIndex: true);
        ParquetReadOptions options = new() { FilterRows = true, MaxDegreeOfParallelism = 1 };

        // Off from the start: the file is read as one without a test is.
        Chosen never = new(["k"], [Int64Type.Default], static _ => false) { OffAfter = 0 };
        Delivery all = Read(path, options with { RowTests = [never] });
        Assert.True(Ids().SequenceEqual(all.Ids));
        Assert.Equal((0, 0, 0, 0), (never.Calls, all.Dense, all.Sparse, all.Masked));

        // Off after the first row group (a batch of its own): the others come whole, by no filter at all.
        Chosen once = new(["k"], [Int64Type.Default], static _ => false) { OffAfter = 1 };
        Delivery rest = Read(path, options with { RowTests = [once] });
        Assert.True(Ids(2000, Rows - 2000).SequenceEqual(rest.Ids));
        Assert.Equal(1, once.Calls);
        Assert.Equal(0, rest.Dense + rest.Sparse + rest.Masked); // the one row group it filtered kept no row: no other column was read

        // Beside a filter the filter goes on alone.
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(5000)));
        Chosen beside = new(["k"], [Int64Type.Default], static _ => false) { OffAfter = 1 };
        Assert.True(Ids(2000, 3000).SequenceEqual(Read(path, options with { Filter = filter, RowTests = [beside] }).Ids));
        Assert.Equal(1, beside.Calls);
    }

    [Fact]
    public void ATestOfAnotherType_OrOfAColumnTheFileLacks_IsNotAsked()
    {
        string path = Write("types.parquet", pageIndex: true);
        ParquetReadOptions options = new() { FilterRows = true };
        Chosen[] none =
        [
            new(["k"], [Int32Type.Default], static _ => false), // an Int64 column
            new(["absent"], [Int64Type.Default], static _ => false),
            new(["k", "absent"], [Int64Type.Default, Int64Type.Default], static _ => false),
            new(["s"], [Int64Type.Default], static _ => false),
        ];
        foreach (Chosen test in none)
        {
            Assert.True(Ids().SequenceEqual(Read(path, options with { RowTests = [test] }).Ids));
            Assert.Equal(0, test.Calls);
        }
        // Without FilterRows no row is left out by anyone.
        Chosen unasked = new(["k"], [Int64Type.Default], static _ => false);
        Assert.True(Ids().SequenceEqual(Read(path, new ParquetReadOptions { RowTests = [unasked] }).Ids));
        Assert.Equal(0, unasked.Calls);
    }

    /// <summary>
    /// A file without offset indexes cannot leave a page out: the rows a test keeps, which lie anywhere, are read masked, where a
    /// filter keeping as few rows has them read by ranges.
    /// </summary>
    [Fact]
    public void WithoutPageIndexes_TheRowsATestKeeps_AreReadMasked()
    {
        string path = Write("masked.parquet", pageIndex: false);
        ParquetReadOptions options = new() { FilterRows = true, MaxDegreeOfParallelism = 1 };
        Delivery tested = Read(path, options with { RowTests = [new Chosen(["k"], [Int64Type.Default], static k => k[0] == 3)] });
        Assert.Equal(Ids().Count(static id => KeyOf(id) == 3), tested.Ids.Count);
        Assert.Equal((0, 0, 5), (tested.Dense, tested.Sparse, tested.Masked));

        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewColumn("k"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(3)));
        Delivery filtered = Read(path, options with { Filter = filter });
        Assert.Equal(tested.Ids, filtered.Ids);
        Assert.Equal(5, filtered.Sparse);

        // Beside that filter, a test that stops asking in the second row group: the first is read masked, the others as the filter's are.
        Delivery once = Read(path, options with { Filter = filter, RowTests = [new Chosen(["g"], [Int32Type.Default], static _ => true) { OffAfter = 2 }] });
        Assert.Equal(tested.Ids, once.Ids);
        Assert.Equal((0, 4, 1), (once.Dense, once.Sparse, once.Masked));
    }

    private static List<long> ReadDataset(ParquetDataset dataset, ParquetReadOptions options)
    {
        using ParquetDatasetReader reader = dataset.OpenReader(options);
        List<long> ids = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var column = (Int64Array)batch.Column("id");
                for (int i = 0; i < batch.Length; i++) ids.Add(column.GetValue(i)!.Value);
            }
        }
        return ids;
    }

    /// <summary>
    /// A file's reader asks a test of its own columns by name: a dataset hands it only the tests whose columns are the files' own, as
    /// it gives them. A value of the path, a number made here or a column it converts would be tested by what the file holds instead.
    /// </summary>
    [Fact]
    public void InADataset_ATestIsAskedOnlyOfTheFilesOwnColumnsAsTheyAre()
    {
        // Files that hold a column named as the partition is, of its type, with other values: the dataset gives the path's.
        string root = Path.Combine(_directory, "hive");
        Write(Path.Combine("hive", "k=100", "a.parquet"), pageIndex: true, first: 0, rows: 3000);
        Write(Path.Combine("hive", "k=200", "a.parquet"), pageIndex: true, first: 3000, rows: 3000);
        using (ParquetDataset hive = ParquetDataset.Open(root))
        {
            Assert.IsType<Int64Type>(hive.PartitionSchema!.GetFieldByName("k").DataType); // as the files' own column of that name is
            Chosen ofPath = new(["k"], [Int64Type.Default], static k => k[0] == 100);
            Assert.True(Ids(0, 6000).SequenceEqual(ReadDataset(hive, new ParquetReadOptions { FilterRows = true, RowTests = [ofPath] }).Order()));
            Assert.Equal(0, ofPath.Calls);
            // A column of the files beside it is tested.
            Chosen own = new(["g"], [Int32Type.Default], static g => g[0] == 3);
            Assert.True(Ids(0, 6000).Where(static id => id % 10 == 3).SequenceEqual(ReadDataset(hive, new ParquetReadOptions { FilterRows = true, RowTests = [own] }).Order()));
            Assert.Equal(6000, own.Asked);
        }

        // The numbers of a file's rows are no column of the files: no one is asked.
        string plain = Path.Combine(_directory, "plain");
        Write(Path.Combine("plain", "a.parquet"), pageIndex: true, first: 0, rows: 3000);
        Write(Path.Combine("plain", "b.parquet"), pageIndex: false, first: 3000, rows: 3000);
        using (ParquetDataset numbered = ParquetDataset.Open(plain, new ParquetDatasetOptions { FileRowIndexColumn = "n", FilePathColumn = "path" }))
        {
            Chosen ofNumbers = new(["n"], [Int64Type.Default], static _ => false);
            Assert.Equal(6000, ReadDataset(numbered, new ParquetReadOptions { FilterRows = true, RowTests = [ofNumbers] }).Count);
            Assert.Equal(0, ofNumbers.Calls);
        }


        // A column the dataset gives as another type than a file holds it: that file is not asked, the others are.
        Schema wider = new([new Field("id", Int64Type.Default, false), new Field("k", Int64Type.Default, true), new Field("g", Int64Type.Default, false), new Field("s", StringType.Default, true)], null);
        string mixed = Path.Combine(_directory, "mixed");
        Write(Path.Combine("mixed", "a.parquet"), pageIndex: true, first: 0, rows: 3000); // g: Int32
        using (ParquetWriter writer = ParquetWriter.Create(Path.Combine(mixed, "b.parquet"), wider, new ParquetWriteOptions { RowGroupRows = 2000 }))
        {
            using RecordBatch narrow = Batch(3000, 3000);
            using var groups = (Int32Array)narrow.Column("g");
            var widened = new Int64Array.Builder();
            for (int i = 0; i < groups.Length; i++) widened.Append(groups.GetValue(i)!.Value);
            using RecordBatch batch = new(wider, [narrow.Column("id"), narrow.Column("k"), widened.Build(), narrow.Column("s")], narrow.Length);
            writer.Write(batch);
            writer.Complete();
        }
        using (ParquetDataset given = ParquetDataset.Open(mixed, new ParquetDatasetOptions { Schema = wider }))
        {
            Chosen ofGroups = new(["g"], [Int64Type.Default], static g => g[0] == 4);
            List<long> ids = ReadDataset(given, new ParquetReadOptions { FilterRows = true, RowTests = [ofGroups] });
            Assert.True(Ids(0, 3000).Concat(Ids(3000, 3000).Where(static id => id % 10 == 4)).SequenceEqual(ids.Order()));
            Assert.Equal(3000, ofGroups.Asked);
            // A test that names the type one file holds, not the dataset's, is asked of no file: not of that one, before it is converted.
            Chosen ofHeld = new(["g"], [Int32Type.Default], static _ => false);
            Assert.Equal(6000, ReadDataset(given, new ParquetReadOptions { FilterRows = true, RowTests = [ofHeld] }).Count);
            Assert.Equal(0, ofHeld.Calls);
        }
    }

    /// <summary>
    /// The most rows to read are counted of the rows delivered: files go on being read while a test leaves rows out, where without one
    /// the rows of the files planned would bound the read.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void InADataset_TheMostRowsAreOfThoseATestKeeps(int threads)
    {
        string root = Path.Combine(_directory, $"most-{threads}");
        for (int f = 0; f < 60; f++) Write(Path.Combine($"most-{threads}", $"{f:00}.parquet"), pageIndex: f % 2 == 0, first: f * 1000L, rows: 1000);
        using ParquetDataset dataset = ParquetDataset.Open(root);
        // One row of a file passes: forty of them take forty files, though the first file alone has more rows than that.
        Chosen few = new(["id"], [Int64Type.Default], static id => id[0] % 1000 == 7);
        List<long> ids = ReadDataset(dataset, new ParquetReadOptions { FilterRows = true, RowTests = [few], MaxRows = 40, MaxDegreeOfParallelism = threads });
        Assert.Equal(Ids(0, 60_000).Where(static id => id % 1000 == 7).Take(40), ids);
        // Without a test the first forty rows are all there is to read.
        Assert.Equal(Ids(0, 40), ReadDataset(dataset, new ParquetReadOptions { MaxRows = 40, MaxDegreeOfParallelism = threads }));
    }
}
