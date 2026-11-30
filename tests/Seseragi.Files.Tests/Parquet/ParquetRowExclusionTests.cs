using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Rows a dataset's files leave out by key (<see cref="DatasetFile.Exclude"/>, Iceberg's equality deletes): keys read
/// whether selected or not and converted to the dataset's types, compound and struct-field keys, each file its own
/// exclusion, with the dataset's filter, row numbers, limits and counts; formats that do not apply it refuse it.
/// </summary>
public sealed class ParquetRowExclusionTests
{
    private readonly MemoryFileStore _store = new();

    private static readonly StructType PointType = new([new Field("x", Int64Type.Default, true)]);

    private static readonly Apache.Arrow.Schema FileSchema = new([
        new Field("id", Int32Type.Default, true), new Field("s", StringType.Default, true), new Field("p", PointType, true)], null);

    /// <summary>A file of rows <paramref name="first"/> .. +<paramref name="count"/>: id, s = "s{id % 3}" (null for id % 5 = 0), p = {x: id * 10}.</summary>
    private string Put(string path, int first, int count)
    {
        var id = new Int32Array.Builder();
        var s = new StringArray.Builder();
        var x = new Int64Array.Builder();
        for (int i = first; i < first + count; i++)
        {
            id.Append(i);
            if (i % 5 == 0) s.AppendNull();
            else s.Append($"s{i % 3}");
            x.Append(i * 10L);
        }
        IArrowArray[] columns = [id.Build(PooledArrowAllocator.Instance), s.Build(PooledArrowAllocator.Instance),
            new StructArray(PointType, count, [x.Build(PooledArrowAllocator.Instance)], ArrowBuffer.Empty, 0)];
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, FileSchema, new ParquetWriteOptions { RowGroupRows = 7, LeaveOpen = true }))
        {
            writer.Write(new RecordBatch(FileSchema, columns, count));
            writer.Complete();
        }
        _store.Add(path, stream.ToArray());
        return path;
    }

    /// <summary>Leaves out the rows whose keys (rendered "a|b", nulls as "null") are in a set.</summary>
    private sealed class KeySet(string[][] keys, params string[] excluded) : RowExclusion(keys)
    {
        private readonly HashSet<string> _excluded = [.. excluded];
        public int Calls;

        public override void Exclude(IReadOnlyList<IArrowArray> keys, int length, Span<ulong> keep)
        {
            Interlocked.Increment(ref Calls);
            for (int row = 0; row < length; row++)
            {
                string key = string.Join('|', keys.Select(k => Text(k, row)));
                if (_excluded.Contains(key)) keep[row >> 6] &= ~(1UL << (row & 63));
            }
        }

        private static string Text(IArrowArray a, int row) => a.IsNull(row) ? "null" : a switch
        {
            Int64Array l => l.GetValue(row)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            Int32Array i => "int:" + i.GetValue(row)!.Value, // the dataset's type is long: never this
            StringArray s => s.GetString(row),
            StringViewArray v => v.GetString(row),
            _ => throw new NotSupportedException(a.Data.DataType.Name),
        };
    }

    private static readonly Apache.Arrow.Schema Given = new([
        new Field("id", Int64Type.Default, true), new Field("s", StringType.Default, true), new Field("p", PointType, true)], null);

    private ParquetDataset Open(params ParquetDatasetFile[] files) =>
        ParquetDataset.Open(files, new ParquetDatasetOptions { Store = _store, Schema = Given });

    private static List<long> Ids(ParquetDataset dataset, ParquetReadOptions options)
    {
        using ParquetDatasetReader reader = dataset.OpenReader(options);
        List<long> ids = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var id = (Int64Array)batch.Column("id");
                for (int r = 0; r < batch.Length; r++) ids.Add(id.GetValue(r)!.Value);
            }
        }
        return ids;
    }

    [Fact]
    public void RowsOfExcludedKeysAreLeftOut_ByTheDatasetsTypes()
    {
        // id is int in the file, long in the dataset: keys are compared converted.
        var exclusion = new KeySet([["id"]], "3", "4", "17");
        using ParquetDataset dataset = Open(new ParquetDatasetFile(Put("a.parquet", 0, 20)) { Exclude = exclusion });
        Assert.Equal([.. Enumerable.Range(0, 20).Where(i => i is not (3 or 4 or 17)).Select(i => (long)i)], Ids(dataset, new ParquetReadOptions()));
        Assert.True(exclusion.Calls >= 3); // a batch per row group of 7
        Assert.Equal(17, dataset.OpenReader(new ParquetReadOptions()).CountRows());
    }

    [Fact]
    public void KeysNotSelectedAreReadAndDropped_CompoundAndStructFieldKeysToo()
    {
        // (s, p.x): rows 1 (s1, 10) and 7 (s1, 70); a null s matches null (row 10: s null, x 100).
        var exclusion = new KeySet([["s"], ["p", "x"]], "s1|10", "s1|70", "null|100", "s2|999");
        using ParquetDataset dataset = Open(new ParquetDatasetFile(Put("a.parquet", 0, 15)) { Exclude = exclusion });
        long[] expected = [.. Enumerable.Range(0, 15).Where(i => i is not (1 or 7 or 10)).Select(i => (long)i)];
        using (ParquetDatasetReader reader = dataset.OpenReader(new ParquetReadOptions { Columns = ["id"] }))
        {
            Assert.Equal(["id"], reader.Schema.FieldsList.Select(f => f.Name));
            List<long> ids = [];
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    Assert.Equal(1, batch.ColumnCount);
                    ids.AddRange(Enumerable.Range(0, batch.Length).Select(r => ((Int64Array)batch.Column(0)).GetValue(r)!.Value));
                }
            }
            Assert.Equal(expected, ids);
        }
        Assert.Equal(expected, Ids(dataset, new ParquetReadOptions { ColumnPaths = [["p", "x"]], Columns = ["id"] }));
    }

    [Fact]
    public void EachFileItsOwnExclusion_WithTheFilterRowNumbersAndLimits()
    {
        ParquetDatasetFile a = new(Put("a.parquet", 0, 20)) { Exclude = new KeySet([["id"]], "2", "5") };
        ParquetDatasetFile b = new(Put("b.parquet", 20, 20)); // none
        ParquetDatasetFile c = new(Put("c.parquet", 40, 20)) { Exclude = new KeySet([["s"]], "s0") };
        using ParquetDataset dataset = Open(a, b, c);
        long[] all = [.. Enumerable.Range(0, 60).Where(i => i is not (2 or 5) && !(i >= 40 && i % 3 == 0 && i % 5 != 0)).Select(i => (long)i)];
        Assert.Equal(all, Ids(dataset, new ParquetReadOptions()));
        Assert.Equal(all, Ids(dataset, new ParquetReadOptions { MaxDegreeOfParallelism = 4 }));
        Assert.Equal(all.Length, dataset.OpenReader(new ParquetReadOptions()).CountRows());
        // The limit counts rows delivered: past the excluded ones, on every thread count.
        foreach (int threads in (int[])[1, 4])
            Assert.Equal(all[..10], Ids(dataset, new ParquetReadOptions { MaxRows = 10, MaxDegreeOfParallelism = threads }));
        // With a filter rows are delivered by: both apply.
        ScalarExpr odd = ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewBinary(BinaryOp.Modulo, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(2))),
            ScalarExpr.NewLiteral(LiteralValue.NewInt64(1)));
        Assert.Equal([.. all.Where(i => i % 2 == 1)], Ids(dataset, new ParquetReadOptions { Filter = odd, FilterRows = true }));
        // Row numbers stay the files' (excluded rows leave gaps).
        using ParquetDatasetReader numbered = dataset.OpenReader(new ParquetReadOptions { RowIndexColumn = "n", Columns = ["id"] });
        foreach (RecordBatch batch in numbered.ReadBatches())
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                    Assert.Equal(((Int64Array)batch.Column("id")).GetValue(r), ((Int64Array)batch.Column("n")).GetValue(r));
            }
        }
    }

    [Fact]
    public void ALimitReachesPastFilesWhoseRowsAreExcluded()
    {
        // Files 0 to 34 deliver none of their rows: a limit of 15 must read on into file 35 (units planned ahead are not
        // bounded by the limit when rows are excluded: more files than are opened ahead), on threads and on one.
        ParquetDatasetFile[] files = [.. Enumerable.Range(0, 40).Select(f => new ParquetDatasetFile(Put($"f{f}.parquet", f * 20, 20))
        {
            Exclude = f < 35 ? new KeySet([["id"]], [.. Enumerable.Range(f * 20, 20).Select(i => i.ToString(System.Globalization.CultureInfo.InvariantCulture))]) : null,
        })];
        using ParquetDataset dataset = Open(files);
        foreach (int threads in (int[])[1, 4])
            Assert.Equal([.. Enumerable.Range(700, 15).Select(i => (long)i)], Ids(dataset, new ParquetReadOptions { MaxRows = 15, MaxDegreeOfParallelism = threads }));
    }

    [Fact]
    public void AKeyAFileLacksIsNull_AndMatchesANullKey()
    {
        // q is the dataset's (a column added after the file was written): the file reads it as nulls, which a null key matches.
        var given = new Apache.Arrow.Schema([.. Given.FieldsList, new Field("q", Int64Type.Default, true)], null);
        ParquetDatasetFile a = new(Put("a.parquet", 0, 6)) { Exclude = new KeySet([["q"]], "null") };
        ParquetDatasetFile b = new(Put("b.parquet", 6, 6)) { Exclude = new KeySet([["q"]], "1") };
        using ParquetDataset dataset = ParquetDataset.Open([a, b], new ParquetDatasetOptions { Store = _store, Schema = given, AllowMissingColumns = true });
        Assert.Equal([.. Enumerable.Range(6, 6).Select(i => (long)i)], Ids(dataset, new ParquetReadOptions { Columns = ["id"] }));
    }

    [Fact]
    public void ExcludedKeysMustBeColumns_AndOtherFormatsRefuse()
    {
        using ParquetDataset bad = Open(new ParquetDatasetFile(Put("a.parquet", 0, 5)) { Exclude = new KeySet([["nope"]], "1") });
        Assert.Contains("'nope', which is no column", Assert.Throws<ArgumentException>(() => bad.OpenReader(new ParquetReadOptions())).Message);

        _store.Add("a.csv", "id\n1\n2\n"u8.ToArray());
        using var csv = Kaminari.Seseragi.Files.Csv.CsvDataset.Open([new Kaminari.Seseragi.Files.Csv.CsvDatasetFile("a.csv") { Exclude = new KeySet([["id"]], "1") }],
            new Kaminari.Seseragi.Files.Csv.CsvDatasetOptions { Store = _store });
        Assert.Contains("read by Parquet and Avro datasets only", Assert.Throws<NotSupportedException>(() => csv.OpenReader()).Message);
    }
}
