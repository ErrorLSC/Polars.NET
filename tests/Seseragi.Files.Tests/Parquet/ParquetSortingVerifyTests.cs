using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Thrift;
using static Seseragi.Files.Tests.Parquet.ParquetPruningTests;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// The reader's check of declared orders (<see cref="ParquetReadOptions.VerifySortingColumns"/>): each row group's
/// rows as read against its declaration (within and across batches, later keys under ties, threads, async), the row
/// named in its row group, key columns read hidden (not selected, struct fields beside a path), keys without an order
/// ending the keys checked, row groups without a declaration, the rows read only (selected rows, pages pruned, rows a
/// filter keeps in every late-materialization mode), datasets (per-file declarations, the file named), typed rows and
/// pyarrow's files.
/// </summary>
public sealed class ParquetSortingVerifyTests
{
    private static readonly string Fixtures = Path.Combine(AppContext.BaseDirectory, "TestData", "parquet-sorting");

    private static ParquetSortingColumn Asc(string column, bool nullsFirst = false) => new(column, false, nullsFirst);
    private static ParquetSortingColumn Desc(string column, bool nullsFirst = false) => new(column, true, nullsFirst);

    private static Int64Array Longs(params long?[] values)
    {
        var b = new Int64Array.Builder();
        foreach (long? v in values) b.Append(v);
        return b.Build(PooledArrowAllocator.Instance);
    }

    private static StringArray Strings(params string?[] values)
    {
        var b = new StringArray.Builder();
        foreach (string? v in values) b.Append(v);
        return b.Build(PooledArrowAllocator.Instance);
    }

    private static readonly Apache.Arrow.Schema AB =
        new([new Field("a", Int64Type.Default, true), new Field("b", StringType.Default, true)], null);

    /// <summary>A file of the batches, each its own row group, declaring <paramref name="keys"/> (rows not checked).</summary>
    private static byte[] Write(Apache.Arrow.Schema schema, ParquetSortingColumn[] keys, IEnumerable<IArrowArray[]> groups, ParquetWriteOptions? options = null)
    {
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, schema, (options ?? new ParquetWriteOptions()) with { SortingColumns = keys, LeaveOpen = true }))
        {
            foreach (IArrowArray[] columns in groups)
            {
                writer.Write(new RecordBatch(schema, columns, columns[0].Length));
                writer.EndRowGroup();
            }
            writer.Complete();
        }
        return stream.ToArray();
    }

    /// <summary>A file of (a, b) row groups declaring <paramref name="keys"/>.</summary>
    private static byte[] AbFile(ParquetSortingColumn[] keys, params (long?[] A, string?[] B)[] groups) =>
        Write(AB, keys, groups.Select(g => (IArrowArray[])[Longs(g.A), Strings(g.B)]));

    private static (long?[], string?[]) G(params long?[] a) => (a, [.. a.Select(_ => "")]);

    /// <summary>The file with each row group's <c>sorting_columns</c> replaced by <paramref name="declare"/>'s (by row group).</summary>
    private static byte[] Declare(byte[] file, Func<int, SortingColumn[]?> declare)
    {
        int length = BinaryPrimitives.ReadInt32LittleEndian(file.AsSpan(file.Length - 8));
        FileMetaData meta = FileMetaData.Parse(file.AsSpan(file.Length - 8 - length, length));
        RowGroup[] groups =
        [
            .. meta.RowGroups.Select((g, i) => new RowGroup
            {
                Columns = g.Columns, TotalByteSize = g.TotalByteSize, NumRows = g.NumRows, SortingColumns = declare(i), FileOffset = g.FileOffset,
                TotalCompressedSize = g.TotalCompressedSize, Ordinal = g.Ordinal,
            }),
        ];
        var patched = new FileMetaData
        {
            Version = meta.Version, Schema = meta.Schema, NumRows = meta.NumRows, RowGroups = groups, KeyValueMetadata = meta.KeyValueMetadata,
            CreatedBy = meta.CreatedBy, ColumnOrders = meta.ColumnOrders,
        };
        var thrift = new ThriftCompactWriter();
        patched.Write(thrift);
        byte[] footer = thrift.ToArray();
        return [.. file.AsSpan(0, file.Length - 8 - length), .. footer, .. BitConverter.GetBytes(footer.Length), .. "PAR1"u8];
    }

    /// <summary>The rows read, a line each (columns joined by '|'), and the schema's names.</summary>
    private static (List<string> Rows, string[] Names) Read(byte[] file, ParquetReadOptions options)
    {
        using var parquet = ParquetFile.Open(file);
        using var reader = parquet.OpenReader(options);
        List<string> rows = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch) rows.AddRange(Lines(batch));
        }
        return (rows, [.. reader.Schema.FieldsList.Select(f => f.Name)]);
    }

    private static IEnumerable<string> Lines(RecordBatch batch)
    {
        Assert.Equal(batch.Schema.FieldsList.Count, batch.ColumnCount);
        for (int i = 0; i < batch.Length; i++) yield return string.Join('|', batch.Arrays.Select(a => CanonicalRender.Value(a, i)));
    }

    private static async Task<List<string>> ReadAsync(byte[] file, ParquetReadOptions options)
    {
        using var parquet = ParquetFile.Open(file);
        await using var reader = parquet.OpenReader(options);
        List<string> rows = [];
        await foreach (RecordBatch batch in reader.ReadBatchesAsync())
        {
            using (batch) rows.AddRange(Lines(batch));
        }
        return rows;
    }

    /// <summary>The rows of a checked read, which must be those of the same read unchecked.</summary>
    private static List<string> Passes(byte[] file, ParquetReadOptions options)
    {
        var (rows, names) = Read(file, options with { VerifySortingColumns = true });
        var (unchecked_, uncheckedNames) = Read(file, options);
        Assert.Equal(uncheckedNames, names);
        Assert.Equal(unchecked_, rows);
        return rows;
    }

    private static string Refused(byte[] file, ParquetReadOptions options) =>
        Assert.Throws<ParquetFormatException>(() => Read(file, options with { VerifySortingColumns = true })).Message;

    private static readonly ParquetReadOptions One = new() { MaxDegreeOfParallelism = 1 };

    // ------------------------------------------------------------------
    // Rows checked
    // ------------------------------------------------------------------

    [Theory]
    [InlineData(1, 65_536)]
    [InlineData(1, 2)]
    [InlineData(4, 65_536)]
    [InlineData(4, 1)]
    public async Task SortedRowGroupsPass_EachInItsOwnOrder(int threads, int batchSize)
    {
        // The second row group starts below the first one's end: declarations order rows within a row group.
        byte[] file = AbFile([Asc("a"), Desc("b", nullsFirst: true)], ([1, 1, 1, 2, null], [null, "z", "y", "q", "q"]), ([0, 5, 5], ["", "b", "a"]));
        var options = new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = batchSize };
        Assert.Equal(8, Passes(file, options).Count);
        Assert.Equal(8, (await ReadAsync(file, options with { VerifySortingColumns = true })).Count);
        Assert.Equal(8, Passes(file, options with { ViewTypes = false }).Count);
    }

    [Theory]
    [InlineData(1, 65_536)]
    [InlineData(1, 2)]
    [InlineData(4, 65_536)]
    [InlineData(4, 2)]
    public async Task ARowOutOfOrderFails_NamingRowGroupRowKeyAndValues(int threads, int batchSize)
    {
        // Batches of 2: the row sits first in its batch, compared with the one kept from the batch before.
        byte[] file = AbFile([Asc("a")], G(1, 2), G(3, 5, 4, 6));
        var options = new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = batchSize };
        const string Expected = "Row 2 of row group 1 sorts before the row read before it by 'a': 4 after 5, while the row group declares its rows sorted "
                                + "by 'a' ascending, nulls last (sorting_columns).";
        Assert.Contains(Expected, Refused(file, options));
        Assert.Contains("read it without ParquetReadOptions.VerifySortingColumns", Refused(file, options));
        var error = await Assert.ThrowsAsync<ParquetFormatException>(() => ReadAsync(file, options with { VerifySortingColumns = true }));
        Assert.Contains(Expected, error.Message);
        // Unchecked, the rows read as they are.
        Assert.Equal(6, Read(file, options).Rows.Count);
    }

    /// <summary>
    /// Rows selected in many short runs, read as runs and masks: only the rows selected are checked (a row out of order
    /// left out passes), and a row out of order among them is named by its number in the row group.
    /// </summary>
    [Fact]
    public void ScatteredSelections_CheckTheRowsSelected()
    {
        byte[] file = AbFile([Asc("a")], G(1, 2), G(3, 9, 5, 4, 6));
        var options = new ParquetReadOptions { MaxDegreeOfParallelism = 1 };
        // Rows 3 and 4 of the file (9 and 5) left out: 3, 4, 6 are in order.
        Assert.Equal(5, Passes(file, options with { Rows = RowRanges.Of([(0, 3), (5, 2)]) }).Count);
        // Row 3 (9) left out: 5 then 4 is out of order, at row 3 of row group 1.
        string error = Refused(file, options with { Rows = RowRanges.Of([(0, 3), (4, 3)]) });
        Assert.Contains("Row 3 of row group 1 sorts before the row read before it by 'a': 4 after 5", error);
    }

    [Fact]
    public void LaterKeysOrderOnlyTiedRows_AndNullsGoWhereDeclared()
    {
        ParquetSortingColumn[] keys = [Asc("a"), Desc("b")];
        Assert.Equal(3, Passes(AbFile(keys, ([1, 2, 3], ["a", "b", "c"])), One).Count);
        Assert.Contains("Row 2 of row group 0 sorts before the row read before it by 'b' (the keys before it tie: 'a'): \"c\" after \"b\"",
            Refused(AbFile(keys, ([1, 2, 2], ["a", "b", "c"])), One));
        Assert.Contains("declares its rows sorted by 'b' descending, nulls last", Refused(AbFile(keys, ([1, 2, 2], ["a", "b", "c"])), One));
        // Nulls last: a null after values is in order, a value after a null is not; nulls first the other way.
        Assert.Equal(3, Passes(AbFile([Asc("a")], G(1, 2, null)), One).Count);
        Assert.Contains("Row 2 of row group 0 sorts before the row read before it by 'a': 3 after null", Refused(AbFile([Asc("a")], G(1, null, 3)), One));
        Assert.Equal(3, Passes(AbFile([Desc("a", nullsFirst: true)], G(null, 2, 1)), One).Count);
        Assert.Contains("by 'a': null after 2", Refused(AbFile([Desc("a", nullsFirst: true)], G(3, 2, null)), One));
    }

    [Fact]
    public void ManyRowGroupsOnManyThreads_TheBreakIsNamedInItsRowGroup()
    {
        const int Groups = 8, Rows = 20_000;
        long?[][] values = [.. Enumerable.Range(0, Groups).Select(g => Enumerable.Range(0, Rows).Select(i => (long?)(i * 2)).ToArray())];
        byte[] sorted = AbFile([Asc("a")], [.. values.Select(v => G(v))]);
        Assert.Equal(Groups * Rows, Passes(sorted, new ParquetReadOptions { MaxDegreeOfParallelism = 4, BatchSize = 4096 }).Count);
        values[5][7777] = 1;
        byte[] broken = AbFile([Asc("a")], [.. values.Select(v => G(v))]);
        foreach (int threads in (int[])[1, 4])
        {
            foreach (int batchSize in (int[])[4096, 65_536])
            {
                Assert.Contains("Row 7777 of row group 5 sorts before the row read before it by 'a': 1 after 15552",
                    Refused(broken, new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = batchSize }));
            }
        }
    }

    [Fact]
    public void StringKeysAreComparedByTheirBytes_InEveryLayout()
    {
        byte[] sorted = AbFile([Asc("b")], ([1, 2, 3, 4], ["Z", "a", "ab", "é"]));
        byte[] broken = AbFile([Asc("b")], ([1, 2, 3, 4], ["a", "abcdefghijklmnopqrstuv", "abcdefghijklmnopqrstu", "b"]));
        // Dictionary-encoded and plain chunks, view and plain layouts.
        foreach (ParquetWriteOptions write in (ParquetWriteOptions[])[new(), new() { Dictionary = false }])
        {
            byte[] s = Write(AB, [Asc("b")], [[Longs(1, 2, 3, 4), Strings("Z", "a", "ab", "é")]], write);
            byte[] b = Write(AB, [Asc("b")], [[Longs(1, 2, 3, 4), Strings("a", "abcdefghijklmnopqrstuv", "abcdefghijklmnopqrstu", "b")]], write);
            foreach (bool views in (bool[])[true, false])
            {
                Assert.Equal(4, Passes(s, One with { ViewTypes = views }).Count);
                Assert.Contains("Row 2 of row group 0 sorts before the row read before it by 'b': \"abcdefghijklmnopqrstu\" after \"abcdefghijklmnopqrstuv\"",
                    Refused(b, One with { ViewTypes = views }));
            }
        }
        Assert.Equal(4, Passes(sorted, One).Count);
        Assert.NotNull(Refused(broken, One));
    }

    [Fact]
    public void NaNIsAboveEveryNumber_InEitherDirection()
    {
        var schema = new Apache.Arrow.Schema([new Field("d", DoubleType.Default, true)], null);
        byte[] File(ParquetSortingColumn key, params double?[] values)
        {
            var d = new DoubleArray.Builder();
            foreach (double? v in values) d.Append(v);
            return Write(schema, [key], [[d.Build(PooledArrowAllocator.Instance)]]);
        }
        // As Polars sorts: ascending NaN after the numbers, descending before them; nulls where declared.
        Assert.Equal(5, Passes(File(Asc("d"), -2, 1, 3, double.NaN, null), One).Count);
        Assert.Equal(5, Passes(File(Desc("d"), double.NaN, double.NaN, 3, 1, null), One).Count);
        Assert.Equal(4, Passes(File(Asc("d", nullsFirst: true), null, -0.0, 0.0, double.NaN), One).Count);
        // pyarrow's descending order (NaN beside the nulls at the end) is not this one.
        Assert.Contains("Row 3 of row group 0 sorts before the row read before it by 'd': NaN after -2",
            Refused(File(Desc("d"), 3, 1, -2, double.NaN, null), One));
    }

    // ------------------------------------------------------------------
    // Key columns read hidden
    // ------------------------------------------------------------------

    [Fact]
    public void KeyColumnsNotSelectedAreReadForTheCheck_AndLeftOut()
    {
        byte[] sorted = AbFile([Asc("a")], G(1, 2, 3));
        byte[] broken = AbFile([Asc("a")], G(1, 3, 2));
        var options = One with { Columns = ["b"] };
        var (rows, names) = Read(sorted, options with { VerifySortingColumns = true });
        Assert.Equal(["b"], names);
        Assert.Equal(["u:", "u:", "u:"], rows);
        Assert.Contains("Row 2 of row group 0 sorts before the row read before it by 'a': 2 after 3", Refused(broken, options));
        // With the row index column first, and on threads.
        Assert.Equal(["0|u:", "1|u:", "2|u:"], Passes(sorted, options with { RowIndexColumn = "i" }));
        Assert.Contains("Row 2 of row group 0", Refused(broken, options with { RowIndexColumn = "i", MaxDegreeOfParallelism = 4 }));
        // No column selected, the row index alone.
        Assert.Equal(["0", "1", "2"], Passes(sorted, One with { Columns = [], RowIndexColumn = "i" }));
        Assert.Contains("Row 2 of row group 0", Refused(broken, One with { Columns = [], RowIndexColumn = "i" }));
    }

    private static readonly StructType SType = new([new Field("x", Int64Type.Default, true), new Field("y", Int64Type.Default, true)]);
    private static readonly Apache.Arrow.Schema SSchema = new([new Field("s", SType, true), new Field("c", Int64Type.Default, true)], null);

    /// <summary>A file of s{x, y = row}, c = 0 declaring s.x (or s.y with <paramref name="y"/> as its values).</summary>
    private static byte[] StructFile(long?[] x, bool[] valid, long?[]? y = null)
    {
        IArrowArray s = TestBatches.Struct(SType, [Longs(x), Longs(y ?? [.. x.Select((_, i) => (long?)i)])], valid);
        return Write(SSchema, [new(["s", y is null ? "x" : "y"])], [[s, Longs([.. x.Select(_ => (long?)0)])]]);
    }

    [Fact]
    public void AStructFieldKeyIsReadBesideTheFieldsAPathSelects()
    {
        byte[] sorted = StructFile([1, 2, 9], [true, true, false]); // s null in the last row: null at s.x, nulls last
        byte[] broken = StructFile([1, 3, 2], [true, true, true]);
        var paths = One with { ColumnPaths = [["s", "y"]] };
        var (rows, _) = Read(sorted, paths with { VerifySortingColumns = true });
        Assert.Equal(["{y:0}", "{y:1}", "null"], rows);
        Assert.Equal(rows, Read(sorted, paths).Rows);
        Assert.Contains("Row 2 of row group 0 sorts before the row read before it by 's.x': 2 after 3", Refused(broken, paths));
        // The struct selected whole, or only the other column.
        Assert.Equal(3, Passes(sorted, One).Count);
        Assert.Contains("by 's.x': 2 after 3", Refused(broken, One));
        Assert.Equal(["0", "0", "0"], Passes(sorted, One with { Columns = ["c"] }));
        Assert.Contains("by 's.x': 2 after 3", Refused(broken, One with { Columns = ["c"], MaxDegreeOfParallelism = 4 }));
        // A value under a null struct is null at the key: after a null (nulls last) no value may come.
        Assert.Contains("by 's.x': 3 after null", Refused(StructFile([1, 2, 3], [true, false, true]), paths));
        // The struct's second field, beside the first or with it.
        byte[] second = StructFile([1, 2, 3], [true, true, true], y: [5, 7, 6]);
        Assert.Equal(["{x:1}", "{x:2}", "{x:3}"], Read(StructFile([1, 2, 3], [true, true, true], y: [5, 6, 7]), One with { ColumnPaths = [["s", "x"]], VerifySortingColumns = true }).Rows);
        Assert.Contains("Row 2 of row group 0 sorts before the row read before it by 's.y': 6 after 7", Refused(second, One with { ColumnPaths = [["s", "x"]] }));
        Assert.Contains("by 's.y': 6 after 7", Refused(second, One));
    }

    // ------------------------------------------------------------------
    // Keys checked
    // ------------------------------------------------------------------

    [Fact]
    public void KeysWithoutAnOrderEndTheKeysChecked()
    {
        // (a, t INT96, c): leaf ordinals 0, 1, 2.
        var schema = new Apache.Arrow.Schema(
            [new Field("a", Int64Type.Default, true), new Field("t", new TimestampType(TimeUnit.Microsecond, "UTC"), true), new Field("c", Int64Type.Default, true)], null);
        var t = new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC"));
        foreach (int day in (int[])[3, 2, 1]) t.Append(new DateTimeOffset(2020, 1, day, 0, 0, 0, TimeSpan.Zero));
        byte[] file = Write(schema, [], [[Longs(1, 1, 1), t.Build(PooledArrowAllocator.Instance), Longs(3, 2, 1)]], new ParquetWriteOptions { Int96Timestamps = true });
        byte[] Declared(params SortingColumn[] keys) => Declare(file, _ => keys);
        var asc = new SortingColumn(0, false, false);
        // INT96 second: a is checked (ties), t and what follows it not.
        Assert.Equal(3, Passes(Declared(asc, new SortingColumn(1, false, false), new SortingColumn(2, false, false)), One).Count);
        // Without it, c is checked under a's ties.
        Assert.Contains("by 'c' (the keys before it tie: 'a'): 2 after 3", Refused(Declared(asc, new SortingColumn(2, false, false)), One));
        // A key named twice ends the keys there (the second time it orders nothing new).
        Assert.Equal(3, Passes(Declared(asc, new SortingColumn(0, true, false), new SortingColumn(2, false, false)), One).Count);
        // A leaf the file lacks, first: nothing is checked.
        Assert.Equal(3, Passes(Declared(new SortingColumn(9, false, false), new SortingColumn(2, false, false)), One).Count);
        Assert.Equal(3, Passes(Declared(new SortingColumn(-1, false, false), new SortingColumn(2, false, false)), One).Count);
    }

    [Fact]
    public void KeysOfValuesWithoutAnOrderEndTheKeysChecked()
    {
        // (n null type: UNKNOWN, v intervals: INTERVAL, a): leaf ordinals 0, 1, 2; a out of order.
        var interval = new IntervalType(IntervalUnit.MonthDayNanosecond);
        var schema = new Apache.Arrow.Schema([new Field("n", NullType.Default, true), new Field("v", interval, true), new Field("a", Int64Type.Default, true)], null);
        var v = new MonthDayNanosecondIntervalArray.Builder();
        foreach (int months in (int[])[3, 1, 2]) v.Append(new Apache.Arrow.Scalars.MonthDayNanosecondInterval(months, 0, 0));
        byte[] file = Write(schema, [], [[new NullArray(3), v.Build(PooledArrowAllocator.Instance), Longs(1, 3, 2)]]);
        Assert.Contains("by 'a': 2 after 3", Refused(Declare(file, _ => [new SortingColumn(2, false, false)]), One));
        Assert.Equal(3, Passes(Declare(file, _ => [new SortingColumn(0, false, false), new SortingColumn(2, false, false)]), One).Count);
        Assert.Equal(3, Passes(Declare(file, _ => [new SortingColumn(1, false, false), new SortingColumn(2, false, false)]), One).Count);
    }

    [Fact]
    public void AKeyEncryptedWithAKeyNotGivenEndsTheKeysChecked()
    {
        // a encrypted with a key of its own, b with the footer's: reading b needs no key of a's, checked or not.
        byte[] footerKey = "0123456789012345"u8.ToArray(), columnKey = "1234567890123450"u8.ToArray();
        var encryption = new ParquetEncryptionOptions(footerKey) { ColumnKeys = new Dictionary<string, ReadOnlyMemory<byte>> { ["a"] = columnKey } };
        byte[] file = Write(AB, [Asc("a"), Asc("b")], [[Longs(1, 3, 2), Strings("x", "y", "z")]], new ParquetWriteOptions { Encryption = encryption });
        using (var parquet = ParquetFile.Open(file, new ParquetDecryptionOptions(footerKey)))
        using (var reader = parquet.OpenReader(One with { Columns = ["b"], VerifySortingColumns = true }))
        {
            Assert.Equal(3, reader.ReadBatches().Sum(batch =>
            {
                using (batch) return batch.Length;
            }));
        }
        // With the key, a is checked.
        using var keyed = ParquetFile.Open(file, new ParquetDecryptionOptions(footerKey) { ColumnKeys = new Dictionary<string, ReadOnlyMemory<byte>> { ["a"] = columnKey } });
        using var checking = keyed.OpenReader(One with { Columns = ["b"], VerifySortingColumns = true });
        var error = Assert.Throws<ParquetFormatException>(() => checking.ReadBatches().Sum(batch =>
        {
            using (batch) return batch.Length;
        }));
        Assert.Contains("Row 2 of row group 0 sorts before the row read before it by 'a': 2 after 3", error.Message);
    }

    [Fact]
    public void RowGroupsWithoutADeclarationAreNotChecked()
    {
        byte[] file = AbFile([Asc("a")], G(3, 1, 2), G(1, 3, 2), G(5, 4));
        Assert.Equal(8, Passes(Declare(file, _ => null), One).Count);
        Assert.Contains("Row 2 of row group 1 sorts before the row read before it by 'a': 2 after 3",
            Refused(Declare(file, g => g == 1 ? [new SortingColumn(0, false, false)] : null), One));
        // Each row group its own declaration: b in row group 1, a in row group 2.
        byte[] own = Declare(AbFile([], ([3, 1, 2], ["a", "b", "c"]), ([1, 3, 2], ["a", "b", "c"]), ([4, 5], ["b", "a"])),
            g => g switch { 1 => [new SortingColumn(1, false, false)], 2 => [new SortingColumn(0, false, false)], _ => null });
        Assert.Equal(8, Passes(own, One with { Columns = ["a"] }).Count);
        Assert.Equal(8, Passes(own, One with { Columns = ["b"], MaxDegreeOfParallelism = 4 }).Count);
        byte[] ownBroken = Declare(AbFile([], ([3, 1, 2], ["a", "b", "c"]), ([1, 3, 2], ["a", "c", "b"]), ([4, 5], ["b", "a"])),
            g => g switch { 1 => [new SortingColumn(1, false, false)], 2 => [new SortingColumn(0, false, false)], _ => null });
        Assert.Contains("Row 2 of row group 1 sorts before the row read before it by 'b': \"b\" after \"c\"", Refused(ownBroken, One with { Columns = ["a"] }));
    }

    [Fact]
    public void PyarrowFilesPass()
    {
        // struct_first: a ASC, b DESC NULLS FIRST (leaf ordinals 2, 3, after the struct's two); list_leaf declares a
        // list's element, bad_index a leaf the file lacks: nothing to check.
        byte[] structFirst = File.ReadAllBytes(Path.Combine(Fixtures, "struct_first.parquet"));
        Assert.Equal(4, Passes(structFirst, One).Count);
        Assert.Equal(4, Passes(structFirst, One with { Columns = ["l"] }).Count);
        Assert.Equal(4, Passes(File.ReadAllBytes(Path.Combine(Fixtures, "list_leaf.parquet")), One).Count);
        Assert.Equal(2, Passes(File.ReadAllBytes(Path.Combine(Fixtures, "bad_index.parquet")), One).Count);
        Assert.Equal(4, Passes(File.ReadAllBytes(Path.Combine(Fixtures, "nan_bounds.parquet")), One).Count);
        // Its declaration broken: b's nulls first, so a null after a value is out of order.
        byte[] swapped = Declare(structFirst, _ => [new SortingColumn(3, false, false)]);
        Assert.Contains("Row 1 of row group 0 sorts before the row read before it by 'b': 5 after null", Refused(swapped, One with { Columns = ["a"] }));
    }

    // ------------------------------------------------------------------
    // The rows read
    // ------------------------------------------------------------------

    [Fact]
    public void SelectedRowsAreChecked_NamedInTheirRowGroup()
    {
        // Row group 1's row 3 (file row 6) sorts before row 2 (file row 5, 9).
        byte[] file = AbFile([Asc("a")], G(0, 1, 2), G(1, 2, 9, 3, 4));
        Assert.Contains("Row 3 of row group 1 sorts before the row read before it by 'a': 3 after 9", Refused(file, One));
        // Without file row 5 the rows read are in order (rows left out are not compared).
        Assert.Equal(7, Passes(file, One with { Rows = RowRanges.FromIndices([0, 1, 2, 3, 4, 6, 7]) }).Count);
        Assert.Equal(4, Passes(file, One with { Rows = RowRanges.FromIndices([3, 4, 6, 7]) }).Count);
        // With it, the break is named by its row in its row group, whatever the rows before it.
        foreach (int threads in (int[])[1, 4])
        {
            Assert.Contains("Row 3 of row group 1 sorts before the row read before it by 'a': 3 after 9",
                Refused(file, new ParquetReadOptions { MaxDegreeOfParallelism = threads, Rows = RowRanges.FromIndices([1, 5, 6]), BatchSize = 1 }));
        }
        Assert.Contains("Row 4 of row group 1 sorts before the row read before it by 'a': 4 after 9",
            Refused(file, One with { Rows = RowRanges.FromIndices([3, 5, 7]), MaxRows = 3 }));
    }

    [Fact]
    public void PagesPrunedAreNotReadToCheckThem()
    {
        // Pages of 10 rows; rows 10..19 hold 50 then 11..19: row 11 breaks the order inside page 1.
        long?[] a = [.. Enumerable.Range(0, 100).Select(i => (long?)i)];
        a[10] = 50;
        byte[] file = Write(AB, [Asc("a")], [[Longs(a), Strings([.. a.Select(_ => "")])]], new ParquetWriteOptions { DataPageRows = 10 });
        Assert.Contains("Row 11 of row group 0 sorts before the row read before it by 'a': 11 after 50", Refused(file, One));
        // A filter whose column index rules page 1 out: its rows are not read, so not checked.
        ScalarExpr filter = Bin(BinaryOp.GtEq, Col("a"), Lit(LiteralValue.NewInt64(60)));
        Assert.Equal(40, Passes(file, One with { Filter = filter }).Count);
        // A filter keeping page 1: the break is found.
        ScalarExpr page1 = Bin(BinaryOp.Lt, Col("a"), Lit(LiteralValue.NewInt64(20)));
        Assert.Contains("Row 11 of row group 0", Refused(file, One with { Filter = page1 }));
    }

    [Theory]
    [InlineData((int)LateMaterialization.Auto)]
    [InlineData((int)LateMaterialization.Dense)]
    [InlineData((int)LateMaterialization.Sparse)]
    [InlineData((int)LateMaterialization.Masked)]
    public void RowsAFilterKeepsAreChecked_AsDelivered_InEveryMode(int way)
    {
        var mode = (LateMaterialization)way;
        // a out of order at row 4 (2 after 9); f the filter's column: the rows with f = 1 are kept.
        var schema = new Apache.Arrow.Schema([new Field("a", Int64Type.Default, true), new Field("f", Int64Type.Default, true), new Field("b", StringType.Default, true)], null);
        byte[] file = Write(schema, [Asc("a")], [[Longs(0, 1, 2, 9, 2, 3, 4, 5), Longs(1, 1, 1, 0, 1, 1, 0, 1), Strings("p", "q", "r", "s", "t", "u", "v", "w")]]);
        byte[] dropped = Write(schema, [Asc("a")], [[Longs(0, 1, 2, 9, 2, 3, 4, 5), Longs(1, 1, 1, 1, 0, 0, 1, 1), Strings("p", "q", "r", "s", "t", "u", "v", "w")]]);
        ScalarExpr keep = Bin(BinaryOp.Eq, Col("f"), Lit(LiteralValue.NewInt64(1)));
        foreach (int batchSize in (int[])[65_536, 3])
        {
            foreach (string[]? columns in (string[]?[])[null, ["b"], ["a", "b"], ["f"]])
            {
                var options = One with { Filter = keep, FilterRows = true, LateMaterialization = mode, BatchSize = batchSize, Columns = columns };
                // file: row 3 (9) dropped, the rows kept in order. dropped: row 3 kept, rows 4 and 5 dropped, row 6 (4) after it.
                Assert.Equal(6, Passes(file, options).Count);
                Assert.Contains("Row 6 of row group 0 sorts before the row read before it by 'a': 4 after 9", Refused(dropped, options));
                Assert.Contains("Row 6 of row group 0", Refused(dropped, options with { RowIndexColumn = "i" }));
            }
        }
    }

    // ------------------------------------------------------------------
    // Datasets and typed rows
    // ------------------------------------------------------------------

    [Fact]
    public void DatasetFilesAreCheckedEachByItsOwnDeclaration_AndTheFileIsNamed()
    {
        var store = new MemoryFileStore();
        store.Add("d/a.parquet", AbFile([Asc("a")], ([1, 2, 3], ["c", "b", "a"])));
        store.Add("d/b.parquet", AbFile([Asc("b")], ([3, 2, 1], ["a", "b", "c"])));
        using var dataset = ParquetDataset.Open("d/*.parquet", new ParquetDatasetOptions { Store = store });
        foreach (string[]? columns in (string[]?[])[null, ["a"], ["b"]])
        {
            using var reader = dataset.OpenReader(new ParquetReadOptions { Columns = columns, VerifySortingColumns = true, MaxDegreeOfParallelism = 4 });
            Assert.Equal(6, reader.ReadBatches().Sum(batch =>
            {
                using (batch) return batch.Length;
            }));
        }
        store.Add("d/c.parquet", AbFile([Asc("b")], ([3, 2, 1], ["a", "c", "b"])));
        using var broken = ParquetDataset.Open("d/*.parquet", new ParquetDatasetOptions { Store = store });
        using var failing = broken.OpenReader(new ParquetReadOptions { Columns = ["a"], VerifySortingColumns = true });
        var error = Assert.Throws<ParquetFormatException>(() => failing.ReadBatches().Sum(batch =>
        {
            using (batch) return batch.Length;
        }));
        Assert.StartsWith("d/c.parquet: Row 2 of row group 0 sorts before the row read before it by 'b': \"b\" after \"c\"", error.Message);
    }

    /// <summary>The order a dataset's rows all come in, as a checked read proves it: one file's proven order, as far as its keys are columns the check reads.</summary>
    [Fact]
    public void ADatasetOfOneFile_HasTheOrderACheckedReadProvesOfItsColumns()
    {
        static string Order(ParquetDatasetOptions? options, params byte[][] files)
        {
            var store = new MemoryFileStore();
            foreach (var (i, file) in files.Index()) store.Add($"d/{i}.parquet", file);
            using var dataset = ParquetDataset.Open("d/*.parquet", (options ?? new ParquetDatasetOptions()) with { Store = store });
            return string.Join(", ", dataset.CheckedOrder);
        }

        ParquetSortingColumn[] keys = [Asc("a"), Desc("b", nullsFirst: true)];
        byte[] whole = AbFile(keys, ([1, 2], ["y", "x"]), ([3, 4], ["b", "a"]));
        Assert.Equal("a ASC NULLS LAST, b DESC NULLS FIRST", Order(null, whole));
        // Whether a key is null in no row the footer counts, or does not.
        static string NoNull(params (long?[] A, string?[] B)[] groups)
        {
            var store = new MemoryFileStore();
            store.Add("d/0.parquet", AbFile([Asc("a"), Asc("b")], groups));
            using var dataset = ParquetDataset.Open("d/*.parquet", new ParquetDatasetOptions { Store = store });
            return string.Join(", ", dataset.CheckedOrder.Where(dataset.HoldsNoNull).Select(static k => k.Path[0]));
        }
        Assert.Equal("a, b", NoNull(([1, 2], ["x", "y"]), ([3, 4], ["a", "b"])));
        Assert.Equal("a", NoNull(([1, 2], ["x", "y"]), ([3, 4], ["a", null])));
        Assert.Equal("b", NoNull(([1, 2], ["x", "y"]), ([3, null], ["a", "b"])));
        // As the footer proves it: a boundary that ties leaves the first key; row groups out of order, or no declaration, nothing.
        Assert.Equal("a ASC NULLS LAST", Order(null, AbFile(keys, ([1, 2], ["y", "x"]), ([2, 4], ["b", "a"]))));
        Assert.Equal("", Order(null, AbFile(keys, ([3, 4], ["y", "x"]), ([1, 2], ["b", "a"]))));
        Assert.Equal("", Order(null, AbFile([], ([1, 2], ["y", "x"]))));
        // Columns given from outside, or matched without case, are not the file's own.
        Assert.Equal("", Order(new ParquetDatasetOptions { Schema = AB }, whole));
        Assert.Equal("", Order(new ParquetDatasetOptions { CaseInsensitiveNames = true }, whole));
        // Given columns with the footer at hand all the same (a file listed with its metadata).
        var listed = new MemoryFileStore();
        listed.Add("d/0.parquet", whole);
        using (var parquet = ParquetFile.Open(whole))
        {
            using var own = ParquetDataset.Open([new ParquetDatasetFile("d/0.parquet", Metadata: parquet.Metadata)], new ParquetDatasetOptions { Store = listed });
            Assert.Equal("a ASC NULLS LAST, b DESC NULLS FIRST", string.Join(", ", own.CheckedOrder));
            using var given = ParquetDataset.Open([new ParquetDatasetFile("d/0.parquet", Metadata: parquet.Metadata)], new ParquetDatasetOptions { Store = listed, Schema = AB });
            Assert.Equal("", string.Join(", ", given.CheckedOrder));
        }
        // A key the check does not read ends the order (INT96 values have none), also where it is so in a later row group alone.
        var schema = new Apache.Arrow.Schema(
            [new Field("a", Int64Type.Default, true), new Field("t", new TimestampType(TimeUnit.Microsecond, "UTC"), true), new Field("c", Int64Type.Default, true)], null);
        IArrowArray[] Group(long a)
        {
            var t = new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC"));
            foreach (int day in (int[])[1, 2]) t.Append(new DateTimeOffset(2020, 1, day, 0, 0, 0, TimeSpan.Zero));
            return [Longs(a, a), t.Build(PooledArrowAllocator.Instance), Longs(1, 2)];
        }
        byte[] stamped = Write(schema, [], [Group(1), Group(2)], new ParquetWriteOptions { Int96Timestamps = true });
        SortingColumn a = new(0, false, false), stamp = new(1, false, false), c = new(2, false, false);
        Assert.Equal("a ASC NULLS LAST, c ASC NULLS LAST", Order(null, Declare(stamped, _ => [a, c])));
        Assert.Equal("a ASC NULLS LAST", Order(null, Declare(stamped, _ => [a, stamp, c])));
        Assert.Equal("", Order(null, Declare(stamped, _ => [stamp, a])));
        // A struct's field is no column of the dataset.
        Assert.Equal("", Order(null, StructFile([1, 2, 9], [true, true, true])));
        using (var parquet = ParquetFile.Open(StructFile([1, 2, 9], [true, true, true]))) Assert.Equal("s.x ASC NULLS LAST", string.Join(", ", parquet.Metadata.FileOrder));
    }

    /// <summary>
    /// The order of several files' rows: the keys every file proves of its own, where each file's rows come behind those of the one before
    /// it by the footers. Behind it, the keys null in no row of any file.
    /// </summary>
    [Fact]
    public void ADatasetOfSeveralFiles_HasTheirOrder_WhereTheyFollowEachOther()
    {
        static string Order(ParquetDatasetOptions? options, params byte[][] files)
        {
            var store = new MemoryFileStore();
            foreach (var (i, file) in files.Index()) store.Add($"d/{i:000}.parquet", file);
            using var dataset = ParquetDataset.Open("d/*.parquet", (options ?? new ParquetDatasetOptions()) with { Store = store });
            return $"{string.Join(", ", dataset.CheckedOrder)}; {string.Join(", ", dataset.CheckedOrder.Where(dataset.HoldsNoNull).Select(static k => k.Path[0]))}";
        }

        const string Both = "a ASC NULLS LAST, b ASC NULLS LAST; a, b", First = "a ASC NULLS LAST; a", None = "; ";
        ParquetSortingColumn[] keys = [Asc("a"), Asc("b")];
        byte[] low = AbFile(keys, ([1, 2], ["x", "y"]), ([3, 4], ["x", "y"])), high = AbFile(keys, ([5, 9], ["a", "b"]));
        Assert.Equal(Both, Order(null, low, high));
        Assert.Equal(Both, Order(null, low, high, AbFile(keys, ([10, 10], ["a", "b"]))));
        // Two files that tie on the first key are ordered by it alone; files not listed in the order have none, wherever among them it breaks.
        Assert.Equal(First, Order(null, low, AbFile(keys, ([4, 5], ["a", "b"]))));
        Assert.Equal(None, Order(null, high, low));
        Assert.Equal(None, Order(null, low, high, AbFile(keys, ([8, 10], ["a", "b"]))));
        Assert.Equal(None, Order(null, low, low));
        // The other way round, and the end the nulls are at: only the last files may hold them there, and the first ones here.
        Assert.Equal("a DESC NULLS LAST; a", Order(null, AbFile([Desc("a")], G(9, 8)), AbFile([Desc("a")], G(7, 5))));
        Assert.Equal(None, Order(null, AbFile([Desc("a")], G(7, 5)), AbFile([Desc("a")], G(9, 8))));
        Assert.Equal("a ASC NULLS LAST; ", Order(null, AbFile([Asc("a")], G(1, 2)), AbFile([Asc("a")], G(3, null)), AbFile([Asc("a")], G(null, null))));
        Assert.Equal(None, Order(null, AbFile([Asc("a")], G(1, null)), AbFile([Asc("a")], G(3, 4))));
        Assert.Equal("a ASC NULLS FIRST; ", Order(null, AbFile([Asc("a", nullsFirst: true)], G(null, 2)), AbFile([Asc("a", nullsFirst: true)], G(3, 4))));
        // A null of a later file's alone.
        Assert.Equal("a ASC NULLS LAST, b ASC NULLS LAST; a", Order(null, low, AbFile(keys, ([5, 9], ["a", null]))));
        // The keys all of them declare; none where one declares none, or another first.
        Assert.Equal(First, Order(null, low, AbFile([Asc("a")], ([5, 9], ["b", "a"]))));
        Assert.Equal(First, Order(null, low, AbFile([Asc("a"), Desc("b")], ([5, 9], ["b", "a"]))));
        Assert.Equal(None, Order(null, low, AbFile([], ([5, 9], ["a", "b"]))));
        Assert.Equal(None, Order(null, low, AbFile([Asc("b")], ([5, 9], ["y", "z"]))));
        // Statistics missing prove nothing, though one row group alone needs none.
        Assert.Equal(None, Order(null, low, Write(AB, keys, [[Longs(5, 9), Strings("a", "b")]], new ParquetWriteOptions { Statistics = false })));
        // Files without rows say nothing either way, wherever they stand.
        byte[] empty = Write(AB, [], []);
        Assert.Equal(Both, Order(null, empty, low, empty, high, empty));
        Assert.Equal(None, Order(null, empty, empty));
        // The columns lie elsewhere in a file: by their names. Or have another type there: the values are the dataset's then, not as the file holds them.
        byte[] turned = Write(new([AB.FieldsList[1], AB.FieldsList[0]], null), keys, [[Strings("a", "b"), Longs(5, 9)]]);
        Assert.Equal(Both, Order(null, low, turned));
        var narrow = new Int32Array.Builder().Append(5).Append(9).Build(PooledArrowAllocator.Instance);
        byte[] other = Write(new([new Field("a", Int32Type.Default, true), AB.FieldsList[1]], null), keys, [[narrow, Strings("a", "b")]]);
        Assert.Equal(None, Order(null, low, other));
        Assert.Equal(None, Order(new ParquetDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }, low, other));
        Assert.Equal(Both, Order(new ParquetDatasetOptions { SchemaMode = DatasetSchemaMode.UnionByName }, low, turned));
        // A later key of another type ends the order before it.
        var wide = new Int64Array.Builder().Append(1).Append(2).Build(PooledArrowAllocator.Instance);
        var small = new Int32Array.Builder().Append(3).Append(4).Build(PooledArrowAllocator.Instance);
        byte[] Pair(IArrowArray b, params long?[] a) => Write(new([AB.FieldsList[0], new Field("b", b.Data.DataType, true)], null), keys, [[Longs(a), b]]);
        Assert.Equal(First, Order(null, Pair(wide, 1, 2), Pair(small, 5, 9)));
        Assert.Equal(None, Order(new ParquetDatasetOptions { Schema = AB }, low, high));
        // As many files as footers are read for it, and one more.
        byte[][] many = [.. Enumerable.Range(0, 65).Select(static i => AbFile([Asc("a")], G(2 * i, 2 * i + 1)))];
        Assert.Equal(First, Order(null, many[..64]));
        Assert.Equal(None, Order(null, many));
    }

    /// <summary>What is read to tell the order of many files: no footer more where the first file says none, the second's where those two do not follow each other; one that cannot be read says none.</summary>
    [Fact]
    public void TheOrderOfFiles_ReadsNoMoreFootersThanItNeeds()
    {
        static (string Order, int Opened) Asked(params byte[][] files)
        {
            var held = new MemoryFileStore();
            foreach (var (i, file) in files.Index()) held.Add($"d/{i:000}.parquet", file);
            var store = new ParquetDatasetSchemaTests.CountingStore(held);
            using var dataset = ParquetDataset.Open("d/*.parquet", new ParquetDatasetOptions { Store = store });
            int before = store.Opened;
            string order = string.Join(", ", dataset.CheckedOrder);
            Assert.Equal(order, string.Join(", ", dataset.CheckedOrder));
            return (order, store.Opened - before);
        }

        byte[][] files = [.. Enumerable.Range(0, 5).Select(static i => AbFile([Asc("a")], G(2 * i, 2 * i + 1)))];
        Assert.Equal(("a ASC NULLS LAST", 4), Asked(files));
        Assert.Equal(("", 0), Asked([AbFile([], G(0, 1)), .. files[1..]]));
        Assert.Equal(("", 1), Asked([files[2], files[1], files[3], files[4]]));
        Assert.Equal("", Asked([files[0], files[1], [1, 2, 3], files[3]]).Order);
    }

    private static long Count(ParquetDataset dataset, ParquetReadOptions options)
    {
        using var reader = dataset.OpenReader(options with { VerifySortingColumns = true });
        return reader.ReadBatches().Sum(batch =>
        {
            using (batch) return batch.Length;
        });
    }

    [Fact]
    public void DatasetsMatchingByFieldIdOrCaseInsensitively_CheckTheFilesKeysUnderTheirOwnNames()
    {
        // The file: z (id 9, not in the dataset: leaf 0 dropped), old_s {old_x (3), y (4)} (1), b (2); key old_s.old_x
        // (leaf 1). The dataset renames old_s to s, old_x to x, and reads b only: the key is read hidden by its id.
        static Field F(string name, IArrowType type, int id) => ArrowFieldIds.With(new Field(name, type, true), id);
        var fileStruct = new StructType([F("old_x", Int64Type.Default, 3), F("y", Int64Type.Default, 4)]);
        var fileSchema = new Apache.Arrow.Schema([F("z", Int64Type.Default, 9), F("old_s", fileStruct, 1), F("b", StringType.Default, 2)], null);
        byte[] File(params long?[] x) => Write(fileSchema, [new(["old_s", "old_x"])],
            [[Longs([.. x.Select(_ => (long?)0)]), TestBatches.Struct(fileStruct, [Longs(x), Longs([.. x])], [.. x.Select(_ => true)]), Strings([.. x.Select(_ => "")])]]);
        var store = new MemoryFileStore();
        store.Add("f/a.parquet", File(1, 2, 3));
        store.Add("f/b.parquet", File(1, 3, 2));
        var given = new Apache.Arrow.Schema([F("b", StringType.Default, 2), F("s", new StructType([F("x", Int64Type.Default, 3), F("y", Int64Type.Default, 4)]), 1)], null);
        using (var dataset = ParquetDataset.Open("f/a.parquet", new ParquetDatasetOptions { Store = store, Schema = given, FieldMatching = ParquetFieldMatching.ByFieldId }))
        {
            Assert.Equal(3, Count(dataset, One with { Columns = ["b"] }));
            Assert.Equal(3, Count(dataset, One with { ColumnPaths = [["s", "y"]] }));
        }
        using (var dataset = ParquetDataset.Open("f/*.parquet", new ParquetDatasetOptions { Store = store, Schema = given, FieldMatching = ParquetFieldMatching.ByFieldId }))
        {
            foreach (ParquetReadOptions options in (ParquetReadOptions[])[One with { Columns = ["b"] }, One with { ColumnPaths = [["s", "y"]] }, One])
                Assert.StartsWith("f/b.parquet: Row 2 of row group 0 sorts before the row read before it by 's.x': 2 after 3",
                    Assert.Throws<ParquetFormatException>(() => Count(dataset, options)).Message);
        }

        // Names matched case-insensitively: the file's A is the dataset's a.
        var upper = new Apache.Arrow.Schema([new Field("A", Int64Type.Default, true), new Field("b", StringType.Default, true)], null);
        store.Add("c/a.parquet", Write(upper, [Asc("A")], [[Longs(1, 2), Strings("", "")]]));
        store.Add("c/b.parquet", Write(upper, [Asc("A")], [[Longs(2, 1), Strings("", "")]]));
        using var insensitive = ParquetDataset.Open("c/*.parquet", new ParquetDatasetOptions { Store = store, Schema = AB, CaseInsensitiveNames = true });
        Assert.StartsWith("c/b.parquet: Row 1 of row group 0 sorts before the row read before it by 'a': 1 after 2",
            Assert.Throws<ParquetFormatException>(() => Count(insensitive, One with { Columns = ["b"] })).Message);
    }

    [Fact]
    public void FilterColumnsAndStructKeysUnderAFilter()
    {
        // The key is the filter's own column: a string key the filter reads as a dictionary, selected or hidden.
        var schema = new Apache.Arrow.Schema([new Field("k", StringType.Default, true), new Field("v", Int64Type.Default, true)], null);
        byte[] file = Write(schema, [Asc("k")], [[Strings("a", "b", "z", "c", "d"), Longs(0, 1, 2, 3, 4)]]);
        ScalarExpr notZ = Bin(BinaryOp.NotEq, Col("k"), Lit(LiteralValue.NewString("z")));
        ScalarExpr all = Bin(BinaryOp.NotEq, Col("k"), Lit(LiteralValue.NewString("y")));
        foreach (int way in (int[])[(int)LateMaterialization.Auto, (int)LateMaterialization.Dense, (int)LateMaterialization.Sparse, (int)LateMaterialization.Masked])
        {
            foreach (string[]? columns in (string[]?[])[null, ["v"], ["k"]])
            {
                var options = One with { FilterRows = true, LateMaterialization = (LateMaterialization)way, Columns = columns };
                Assert.Equal(4, Passes(file, options with { Filter = notZ }).Count);
                Assert.Contains("Row 3 of row group 0 sorts before the row read before it by 'k': \"c\" after \"z\"", Refused(file, options with { Filter = all }));
            }
        }
        // A struct key read hidden under a filter (the rows then read sparsely).
        byte[] broken = StructFile([1, 3, 2], [true, true, true]);
        ScalarExpr c0 = Bin(BinaryOp.Eq, Col("c"), Lit(LiteralValue.NewInt64(0)));
        Assert.Contains("by 's.x': 2 after 3", Refused(broken, One with { Filter = c0, FilterRows = true, Columns = ["c"] }));
        Assert.Equal(3, Passes(StructFile([1, 2, 3], [true, true, true]), One with { Filter = c0, FilterRows = true, Columns = ["c"] }).Count);
    }

    public sealed record OnlyB(string B);

    [Fact]
    public void TypedRowsAreChecked_ByKeysTheTypeLacks()
    {
        var schema = new Apache.Arrow.Schema([new Field("A", Int64Type.Default, true), new Field("B", StringType.Default, true)], null);
        byte[] sorted = Write(schema, [Asc("A")], [[Longs(1, 2), Strings("x", "y")]]);
        byte[] broken = Write(schema, [Asc("A")], [[Longs(2, 1), Strings("x", "y")]]);
        using (var parquet = ParquetFile.Open(sorted))
        using (var reader = parquet.OpenReader<OnlyB>(options: new ParquetReadOptions { VerifySortingColumns = true }))
            Assert.Equal([new OnlyB("x"), new OnlyB("y")], reader.ReadRows().ToList());
        using (var parquet = ParquetFile.Open(broken))
        using (var reader = parquet.OpenReader<OnlyB>(options: new ParquetReadOptions { VerifySortingColumns = true }))
        {
            var error = Assert.Throws<ParquetFormatException>(() => reader.ReadRows().ToList());
            Assert.Contains("Row 1 of row group 0 sorts before the row read before it by 'A': 1 after 2", error.Message);
        }
    }
}
