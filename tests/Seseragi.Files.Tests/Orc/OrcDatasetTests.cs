using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Orc.HandBuiltOrc;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// ORC datasets (the reading Iceberg tables need): files read as one table a stripe at a time, side by side; rows
/// selected by number (stripes holding none not read), numbered across files and within each, filtered, left out by
/// key; columns matched by Iceberg field id or a name mapping and read straight in the dataset's types.
/// </summary>
public sealed class OrcDatasetTests : IDisposable
{
    private static readonly string Data = Path.Combine(AppContext.BaseDirectory, "TestData", "orc");

    private readonly string _root = Directory.CreateTempSubdirectory("seseragi-orc-dataset-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private static string Fixture(string name) => Path.Combine(Data, "datasets", name);

    /// <summary>The rows pyarrow wrote to fixture <paramref name="name"/> (its IPC copy).</summary>
    private static List<string> Source(string name)
    {
        using IpcFile file = IpcFile.Open(Fixture(name + ".arrow"));
        using IpcReader reader = file.OpenReader();
        return ArrowRender.Rows(reader.ReadBatches());
    }

    /// <summary>The schema pyarrow wrote the wide fixtures with (timestamps in microseconds).</summary>
    private static Schema WideSchema()
    {
        using IpcFile file = IpcFile.Open(Fixture("wide_a.arrow"));
        return file.Schema;
    }

    private static string[] Wide => [Fixture("wide_a.orc"), Fixture("wide_b.orc"), Fixture("wide_c.orc")];

    private static List<string> Rows(OrcDatasetReader reader) => ArrowRender.Rows(reader.ReadBatches());

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(-1)]
    public async Task Files_read_as_their_concatenation_whatever_the_threads(int threads)
    {
        using OrcDataset dataset = OrcDataset.Open(Wide, new OrcDatasetOptions { Schema = WideSchema() });
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = threads });
        List<string> expected = [.. Source("wide_a"), .. Source("wide_b"), .. Source("wide_c")];
        Assert.Equal(801, expected.Count);
        Assert.Equal(expected, Rows(reader));
        Assert.Equal(5 + 6 + 1, reader.StripesRead);
        List<string> read = [];
        await foreach (RecordBatch batch in reader.ReadBatchesAsync())
        {
            using (batch) read.AddRange(ArrowRender.Rows(batch));
        }
        Assert.Equal(expected, read);
        // Timestamps in microseconds decode straight into them: years 1 and 9999 read (microseconds from 1970).
        Assert.Contains(expected, r => r.Contains(" | -62135596800000000 | "));
        Assert.Contains(expected, r => r.Contains(" | 253402300799999999 | "));
    }

    /// <summary>A binary column is read as binaries of a given width, never as decimals, which are such binaries by their class in Arrow alone.</summary>
    [Fact]
    public void Binary_columns_are_not_read_as_decimals()
    {
        string path = Path.Combine(Directory.CreateTempSubdirectory("orc-binary-").FullName, "b.orc");
        try
        {
            var values = new BinaryArray.Builder();
            values.Append(((byte[])[.. Enumerable.Range(1, 16).Select(static b => (byte)b)]).AsSpan());
            Schema schema = new([new Field("b", BinaryType.Default, true)], null);
            using (FileStream file = new(path, FileMode.CreateNew))
            using (OrcWriter writer = OrcWriter.Create(file, schema))
            {
                writer.Write(new RecordBatch(schema, [values.Build(PooledArrowAllocator.Instance)], 1));
                writer.Complete();
            }
            foreach (IArrowType type in (IArrowType[])[new Decimal32Type(9, 2), new Decimal64Type(18, 2), new Decimal128Type(38, 2), new Decimal256Type(40, 2)])
            {
                Exception refused = Assert.ThrowsAny<Exception>(() =>
                {
                    using OrcDataset dataset = OrcDataset.Open(path, new OrcDatasetOptions { Schema = new Schema([new Field("b", type, true)], null) });
                    using OrcDatasetReader reader = dataset.OpenReader();
                    Rows(reader);
                });
                Assert.Contains("cannot be read as " + ArrowTypes.Describe(type), refused.Message);
                // The file's own reader leaves the column as it is.
                using OrcFile file = OrcFile.Open(path);
                using OrcReader own = file.OpenReader(new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["b"] = type } });
                Assert.IsType<BinaryType>(own.Schema.FieldsList[0].DataType);
            }
        }
        finally
        {
            Directory.Delete(Path.GetDirectoryName(path)!, recursive: true);
        }
    }

    [Fact]
    public void Without_a_schema_in_microseconds_timestamps_beyond_nanoseconds_are_refused_naming_the_file()
    {
        using OrcDataset dataset = OrcDataset.Open(Wide);
        Assert.Equal(TimeUnit.Nanosecond, ((TimestampType)dataset.Schema.GetFieldByName("ts").DataType).Unit);
        using OrcDatasetReader reader = dataset.OpenReader();
        var e = Assert.Throws<OrcFormatException>(() => Rows(reader));
        Assert.Contains(Fixture("wide_a.orc"), e.Message);
        Assert.Contains("coarser unit", e.Message);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void Rows_select_rows_by_number_stripes_holding_none_are_not_read_and_the_file_row_index_keeps_their_numbers(int threads)
    {
        // wide_a: stripes of 100 rows; wide_b: of 50; wide_c: one row, none selected.
        OrcDatasetFile a = new(Fixture("wide_a.orc"), Rows: RowRanges.Of([(120, 30)]));
        OrcDatasetFile b = new(Fixture("wide_b.orc"), Rows: RowRanges.Of([(0, 1), (299, 1)]));
        OrcDatasetFile c = new(Fixture("wide_c.orc"), Rows: RowRanges.Empty);
        using OrcDataset dataset = OrcDataset.Open([a, b, c], new OrcDatasetOptions { Schema = WideSchema(), FileRowIndexColumn = "_pos" });
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = threads, RowIndexColumn = "_row" });
        List<string> sa = Source("wide_a"), sb = Source("wide_b");
        List<string> expected =
        [
            .. Enumerable.Range(120, 30).Select(i => $"{i} | {sa[i]} | {i}"),
            $"500 | {sb[0]} | 0",
            $"799 | {sb[299]} | 299",
        ];
        Assert.Equal(expected, Rows(reader));
        Assert.Equal(1 + 2, reader.StripesRead);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void Rows_selected_with_the_file_and_by_the_file_row_index_are_those_both_keep(int threads)
    {
        // The file selects rows 100..299; the filter's conjunct over the file row index, rows from 250.
        OrcDatasetFile a = new(Fixture("wide_a.orc"), Rows: RowRanges.Of([(100, 200)]));
        using OrcDataset dataset = OrcDataset.Open([a], new OrcDatasetOptions { Schema = WideSchema(), FileRowIndexColumn = "_pos" });
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewColumn("_pos"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(250)));
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Columns = ["id"], Filter = filter, FilterRows = true, MaxDegreeOfParallelism = threads });
        Assert.Equal([.. Enumerable.Range(250, 50).Select(i => $"{i} | {i}")], Rows(reader));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void Filters_keep_their_rows_partition_values_in_place_and_the_row_index_counts_files_left_out(int threads)
    {
        // Partition values given with the files: p = 0, 1, 2.
        OrcDatasetFile[] files = [.. Wide.Select((path, p) => new OrcDatasetFile(path, PartitionValues: new Dictionary<string, object?> { ["p"] = (long)p }))];
        var options = new OrcDatasetOptions { Schema = WideSchema(), PartitionSchema = new Schema([new Field("p", Int64Type.Default, true)], null) };
        using OrcDataset dataset = OrcDataset.Open(files, options);
        List<string> ids = [.. Enumerable.Range(0, 801).Select(i => i.ToString(System.Globalization.CultureInfo.InvariantCulture))];

        // A conjunct over p alone decides the files read; the row index still counts the others' rows.
        ScalarExpr onlyB = ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewColumn("p"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1)));
        using (OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Filter = onlyB, FilterRows = true, Columns = ["id"], RowIndexColumn = "_row", MaxDegreeOfParallelism = threads }))
        {
            Assert.Equal([false, true, false], reader.FilesRead);
            Assert.True(reader.FiltersExactly);
            Assert.Equal([.. Enumerable.Range(500, 300).Select(i => $"{i} | {i}")], Rows(reader));
            Assert.Equal(0, reader.FilesFilteredAfter); // filtered exactly as they are read: none again after converting
        }

        // "p = 1 OR id < 5": true in p=1's file, "id < 5" in the others (their own filters).
        ScalarExpr either = ScalarExpr.NewBinary(BinaryOp.Or, onlyB,
            ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(5))));
        using (OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Filter = either, FilterRows = true, Columns = ["id", "p"], MaxDegreeOfParallelism = threads }))
        {
            Assert.True(reader.FiltersExactly);
            Assert.Equal([.. Enumerable.Range(0, 5).Select(i => $"{i} | 0"), .. Enumerable.Range(500, 300).Select(i => $"{i} | 1")], Rows(reader));
            Assert.Equal(0, reader.FilesFilteredAfter); // each file's filter exact as read: none filtered again after converting
        }

        // A limit counts the rows delivered across the files.
        using (OrcDatasetReader limited = dataset.OpenReader(new OrcReadOptions { Columns = ["id"], MaxRows = 520, MaxDegreeOfParallelism = threads }))
            Assert.Equal(ids.Take(520), Rows(limited));
    }

    [Fact]
    public void Files_of_other_columns_unite_by_name_their_types_widened()
    {
        // other.orc: id as int32, s, extra; wide_c: every wide column.
        using OrcDataset dataset = OrcDataset.Open([Fixture("wide_c.orc"), Fixture("other.orc")],
            new OrcDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName });
        Assert.Equal("int64", ArrowTypes.Describe(dataset.Schema.GetFieldByName("id").DataType));
        Assert.True(dataset.Schema.GetFieldIndex("extra") >= 0);
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Columns = ["id", "s", "extra"] });
        List<string> rows = Rows(reader);
        Assert.Equal(121, rows.Count);
        Assert.StartsWith("800 | ", rows[0]);
        Assert.EndsWith(" | null", rows[0]);
        Assert.Equal("900 | null | \"e0\"", rows[1]); // s is null every 5th row
    }

    /// <summary>An Iceberg-shaped file: uid BINARY (a UUID), t LONG (a time), ts TIMESTAMP, n INT; two rows; ids from 1 when <paramref name="ids"/>.</summary>
    private string IcebergFile(string name, bool ids, int first)
    {
        (string, string)[]? Attributes(int id, params (string, string)[] more) => ids ? [("iceberg.id", id.ToString(System.Globalization.CultureInfo.InvariantCulture)), .. more] : null;
        byte[] uuids = [.. Enumerable.Range(0, 32).Select(i => (byte)(first + i))];
        byte[] bytes = File(
            [
                new(Struct, [1, 2, 3, 4], ["uid", "t", "ts", "n"]),
                new(Binary, Attributes: Attributes(1, ("iceberg.binary-type", "UUID"))),
                new(Long, Attributes: Attributes(2, ("iceberg.long-type", "TIME"))),
                new(Timestamp, Attributes: Attributes(3)),
                new(Int, Attributes: Attributes(4)),
            ], 2,
            [
                new(1, Length, Integers(false, 16, 16)), new(1, HandBuiltOrc.Data, uuids),
                new(2, HandBuiltOrc.Data, Integers(true, 1_000_000, 86_399_999_999)),
                new(3, HandBuiltOrc.Data, Integers(true, 0, 86_400)), new(3, Secondary, Integers(false, 2000 << 3, 0)),
                new(4, HandBuiltOrc.Data, Integers(true, first, first + 1)),
            ]);
        string path = Path.Combine(_root, name);
        System.IO.File.WriteAllBytes(path, bytes);
        return path;
    }

    private static Field Id(string name, IArrowType type, int id) =>
        new(name, type, true, [new(ArrowFieldIds.MetadataKey, id.ToString(System.Globalization.CultureInfo.InvariantCulture))]);

    /// <summary>An Iceberg table's schema: uuid, time, timestamp (µs), long (an int promoted), and a column added later.</summary>
    private static readonly Schema Table = new(
    [
        Id("id_uuid", new FixedSizeBinaryType(16), 1),
        Id("at", new Time64Type(TimeUnit.Microsecond), 2),
        Id("when", new TimestampType(TimeUnit.Microsecond, (string?)null), 3),
        Id("number", Int64Type.Default, 4),
        Id("added", StringViewType.Default, 5),
    ], null);

    [Fact]
    public void ByFieldId_files_match_the_schema_by_their_ids_and_files_without_ids_by_the_name_mapping_in_the_tables_types()
    {
        string a = IcebergFile("a.orc", ids: true, first: 10), b = IcebergFile("b.orc", ids: false, first: 20);
        var mapping = new NameMapping([new MappedField(1, ["uid"]), new MappedField(2, ["t"]), new MappedField(3, ["ts"]), new MappedField(4, ["n"])]);
        using OrcDataset dataset = OrcDataset.Open([a, b], new OrcDatasetOptions
        {
            Schema = Table,
            FieldMatching = OrcFieldMatching.ByFieldId,
            NameMapping = mapping,
            AllowMissingColumns = true,
        });
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = 2 });
        Assert.Equal(["id_uuid", "at", "when", "number", "added"], reader.Schema.FieldsList.Select(f => f.Name));
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        Assert.Equal(2, batches.Count);
        for (int f = 0; f < 2; f++)
        {
            RecordBatch batch = batches[f];
            int first = f == 0 ? 10 : 20;
            Assert.Equal([.. Enumerable.Range(first, 16).Select(i => (byte)i)], ((FixedSizeBinaryArray)batch.Column(0)).GetBytes(0).ToArray());
            Assert.Equal([1_000_000L, 86_399_999_999L], ((Time64Array)batch.Column(1)).Values.ToArray());
            // 2015-01-01 00:00:00.000002 and a day later.
            Assert.Equal([1_420_070_400_000_002L, 1_420_156_800_000_000L], ((TimestampArray)batch.Column(2)).Values.ToArray());
            Assert.Equal([(long)first, first + 1L], ((Int64Array)batch.Column(3)).Values.ToArray());
            Assert.Equal(2, batch.Column(4).NullCount);
            batch.Dispose();
        }

        // Without the mapping, the file without ids is refused by name.
        using OrcDataset unmapped = OrcDataset.Open([b], new OrcDatasetOptions { Schema = Table, FieldMatching = OrcFieldMatching.ByFieldId, AllowMissingColumns = true });
        using OrcDatasetReader refusing = unmapped.OpenReader();
        var e = Assert.Throws<OrcFormatException>(() => Rows(refusing));
        Assert.Contains(b, e.Message);
        Assert.Contains("no field ids", e.Message);
    }

    [Fact]
    public void A_value_that_does_not_fit_the_tables_type_is_refused_naming_the_file_and_column()
    {
        // A UUID column of 16-byte values read as 8 bytes: refused, not cut.
        string a = IcebergFile("a.orc", ids: true, first: 0);
        var narrow = new Schema([Id("id_uuid", new FixedSizeBinaryType(8), 1)], null);
        using OrcDataset dataset = OrcDataset.Open([a], new OrcDatasetOptions { Schema = narrow, FieldMatching = OrcFieldMatching.ByFieldId });
        using OrcDatasetReader reader = dataset.OpenReader();
        var e = Assert.Throws<OrcFormatException>(() => Rows(reader));
        Assert.Contains(a, e.Message);
        Assert.Contains("'id_uuid'", e.Message);
        Assert.Contains("16 bytes, not the 8", e.Message);
    }

    [Fact]
    public void An_Iceberg_written_file_reads_by_its_ids_under_other_names()
    {
        // Apache ORC's complextypes_iceberg.orc (Iceberg Java): ids on every field, nested lists, maps and structs.
        string path = Path.Combine(Data, "apache", "complextypes_iceberg.orc");
        using OrcFile file = OrcFile.Open(path);
        List<string> plain;
        using (OrcReader own = file.OpenReader()) plain = ArrowRender.Rows(own.ReadBatches());
        Schema renamed = new([.. file.Schema.FieldsList.Select(f => new Field("t_" + f.Name, f.DataType, true, f.Metadata))], null);
        using OrcDataset dataset = OrcDataset.Open(path, new OrcDatasetOptions { Schema = renamed, FieldMatching = OrcFieldMatching.ByFieldId });
        using OrcDatasetReader reader = dataset.OpenReader();
        Assert.All(reader.Schema.FieldsList, f => Assert.StartsWith("t_", f.Name));
        Assert.Equal(plain, Rows(reader));
    }

    [Theory]
    [InlineData("list view")]
    [InlineData("large list view")]
    public void Struct_fields_under_a_list_view_are_matched_by_id_not_by_name(string layout)
    {
        // A file's list element struct: "A" of id 99 (the schema's "A" has id 9) and "x" of id 9; one row [{1, 10}, {2, 20}].
        static (string, string)[] IcebergId(int id) => [("iceberg.id", id.ToString(System.Globalization.CultureInfo.InvariantCulture))];
        string path = Path.Combine(_root, "a.orc");
        System.IO.File.WriteAllBytes(path, HandBuiltOrc.File(
        [
            new(Struct, [1], ["items"]),
            new(List, [2], Attributes: IcebergId(8)),
            new(Struct, [3, 4], ["A", "x"], Attributes: IcebergId(13)),
            new(Int, Attributes: IcebergId(99)),
            new(Int, Attributes: IcebergId(9)),
        ], rows: 1,
        [
            new Part(1, Length, Integers(false, 2)),
            new Part(3, HandBuiltOrc.Data, Integers(true, 1, 2)),
            new Part(4, HandBuiltOrc.Data, Integers(true, 10, 20)),
        ]));
        Field element = Id("element", new StructType([Id("A", Int32Type.Default, 9)]), 13);
        IArrowType type = layout == "list view" ? new ListViewType(element) : new LargeListViewType(element);
        using OrcDataset dataset = OrcDataset.Open(path, new OrcDatasetOptions { Schema = new Schema([Id("items", type, 8)], null), FieldMatching = OrcFieldMatching.ByFieldId });
        using OrcDatasetReader reader = dataset.OpenReader();
        // The values of id 9, under the schema's name.
        Assert.Equal(["[{A: 10}, {A: 20}]"], Rows(reader));
    }

    [Fact]
    public void A_file_whose_ids_lie_only_below_a_list_matches_by_them_not_as_a_file_without_ids()
    {
        // Ids only on the list's element struct and its field: the file has ids, so no name mapping is asked for (the
        // top-level column, without one, matches nothing: read as nulls).
        static (string, string)[] IcebergId(int id) => [("iceberg.id", id.ToString(System.Globalization.CultureInfo.InvariantCulture))];
        string path = Path.Combine(_root, "below.orc");
        System.IO.File.WriteAllBytes(path, HandBuiltOrc.File(
        [
            new(Struct, [1], ["items"]),
            new(List, [2]),
            new(Struct, [3], ["x"], Attributes: IcebergId(13)),
            new(Int, Attributes: IcebergId(9)),
        ], rows: 1,
        [
            new Part(1, Length, Integers(false, 1)),
            new Part(3, HandBuiltOrc.Data, Integers(true, 10)),
        ]));
        Field element = Id("element", new StructType([Id("A", Int32Type.Default, 9)]), 13);
        using OrcDataset dataset = OrcDataset.Open(path, new OrcDatasetOptions
        {
            Schema = new Schema([Id("items", new ListType(element), 8)], null),
            FieldMatching = OrcFieldMatching.ByFieldId,
            AllowMissingColumns = true,
        });
        using OrcDatasetReader reader = dataset.OpenReader();
        Assert.Equal(["null"], Rows(reader));
    }

    /// <summary>Leaves out the rows whose id is one of a few.</summary>
    private sealed class Ids(params long[] excluded) : RowExclusion([["id"]])
    {
        public override void Exclude(IReadOnlyList<IArrowArray> keys, int length, Span<ulong> keep)
        {
            var ids = (Int64Array)keys[0];
            for (int row = 0; row < length; row++)
            {
                if (ids.GetValue(row) is long id && excluded.Contains(id)) keep[row >> 6] &= ~(1UL << (row & 63));
            }
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void Rows_left_out_by_key_are_not_delivered_their_keys_read_without_being_selected(int threads)
    {
        OrcDatasetFile a = new(Fixture("wide_a.orc")) { Exclude = new Ids(3, 150, 499) };
        OrcDatasetFile b = new(Fixture("wide_b.orc"), Rows: RowRanges.Of([(0, 10)])) { Exclude = new Ids(502) };
        using OrcDataset dataset = OrcDataset.Open([a, b], new OrcDatasetOptions { Schema = WideSchema() });
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Columns = ["s"], MaxDegreeOfParallelism = threads });
        List<string> sa = Source("wide_a"), sb = Source("wide_b");
        List<string> expected = [.. Enumerable.Range(0, 500).Where(i => i is not (3 or 150 or 499)).Select(i => S(sa[i])), .. Enumerable.Range(0, 10).Where(i => i != 2).Select(i => S(sb[i]))];
        Assert.Equal(expected, Rows(reader));

        // The s column as the rendered source row holds it (its 6th field).
        static string S(string row) => row.Split(" | ")[5];
    }

    [Fact]
    public void With_threads_to_share_stripes_decode_their_columns_side_by_side_within_the_threads_reading_the_same_rows()
    {
        using OrcDataset dataset = OrcDataset.Open(Wide, new OrcDatasetOptions { Schema = WideSchema() });
        List<string> expected = [.. Source("wide_a"), .. Source("wide_b"), .. Source("wide_c")];
        using (OrcDatasetReader one = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = 1 }))
        {
            Assert.Equal(expected, Rows(one));
            Assert.Equal(0, one.StripesSideBySide);
            Assert.Equal(1, one.PeakDecoding);
        }
        using OrcDatasetReader four = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = 4 });
        Assert.Equal(expected, Rows(four));
        Assert.Equal(12, four.StripesSideBySide);
        // Stripes and their columns share the 4 threads, each counted once (and the consumer's own when it reads a stripe).
        Assert.InRange(four.PeakDecoding, 1, 4 + 1);
        Assert.InRange(four.PeakHelperDecoding, 0, 4);
        Assert.InRange(four.PeakThreads, 1, 4 + 1);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void Of_several_damaged_columns_the_first_ones_error_is_reported_whether_they_decode_side_by_side_or_not(int threads)
    {
        Node[] types = [new(Struct, [1, 2], ["a", "b"]), new(Dec, Precision: 5, Scale: 2), new(Dec, Precision: 5, Scale: 2)];
        byte[] file = File(types, 2,
        [
            new(1, HandBuiltOrc.Data, Varints(12345, -100000)), new(1, Secondary, Integers(true, 2, 2)),
            new(2, HandBuiltOrc.Data, Varints(100000, 1)), new(2, Secondary, Integers(true, 2, 2)),
        ]);
        string path = Path.Combine(_root, "two.orc");
        System.IO.File.WriteAllBytes(path, file);
        using OrcDataset dataset = OrcDataset.Open([new OrcDatasetFile(path)]);
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = threads });
        var e = Assert.Throws<OrcFormatException>(() => Rows(reader));
        Assert.Contains(path, e.Message);
        Assert.Contains("ORC column 'a' of stripe 0: value 1 (-100000 × 10^-2) does not fit decimal(5, 2)", e.Message);
        Assert.Equal(threads > 1 ? 1 : 0, reader.StripesSideBySide);
    }

    [Fact]
    public void A_damaged_file_fails_naming_it_after_the_rows_of_the_files_before()
    {
        byte[] bytes = System.IO.File.ReadAllBytes(Fixture("wide_b.orc"));
        string damaged = Path.Combine(_root, "damaged.orc");
        System.IO.File.WriteAllBytes(damaged, bytes[..^20]);
        using OrcDataset dataset = OrcDataset.Open([new OrcDatasetFile(Fixture("wide_a.orc")), new OrcDatasetFile(damaged)], new OrcDatasetOptions { Schema = WideSchema() });
        using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { MaxDegreeOfParallelism = 4 });
        List<string> read = [];
        var e = Assert.ThrowsAny<Exception>(() =>
        {
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch) read.AddRange(ArrowRender.Rows(batch));
            }
        });
        Assert.Contains(damaged, e.Message);
        Assert.Equal(Source("wide_a"), read);
    }
}
