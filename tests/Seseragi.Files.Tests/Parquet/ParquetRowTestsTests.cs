using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Pruning;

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

        /// <summary>The call that fails (the first is 1).</summary>
        public int FailAt { get; init; }

        public IReadOnlyList<string> Columns => columns;

        public IReadOnlyList<IArrowType> Types => types;

        public bool Asks => Volatile.Read(ref Calls) < OffAfter;

        public bool ComesFirst { get; init; }

        public void Keep(ReadOnlySpan<IArrowArray> arrays, int length, Span<ulong> keep)
        {
            if (Interlocked.Increment(ref Calls) == FailAt) throw new InvalidOperationException("the test failed");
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
                        BooleanArray a => a.GetValue(i) is { } flag ? flag ? 1 : 0 : null,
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

    private sealed record Delivery(List<long> Ids, int Dense, int Sparse, int Masked, long Kept, int Tested = 0);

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
        return new Delivery(ids, reader.DenseUnits, reader.SparseUnits, reader.MaskedUnits, reader.RowsKept, reader.TestedUnits);
    }

    private static IEnumerable<long> Ids(long first = 0, int rows = Rows) => Enumerable.Range(0, rows).Select(i => first + i);

    /// <summary>A file with a list and a flag beside the columns, and strings of few values (a dictionary).</summary>
    private string WriteMore(string name, bool pageIndex)
    {
        Schema schema = new([.. s_schema.FieldsList, new Field("tag", StringType.Default, true), new Field("list", new ListType(Int64Type.Default), true),
            new Field("flag", BooleanType.Default, true)], null);
        string path = Path.Combine(_directory, name);
        using ParquetWriter writer = ParquetWriter.Create(path, schema, new ParquetWriteOptions { RowGroupRows = 2000, DataPageRows = 300, PageIndex = pageIndex });
        using RecordBatch plain = Batch(0, Rows);
        var tags = new StringArray.Builder();
        var lists = new ListArray.Builder(Int64Type.Default);
        var items = (Int64Array.Builder)lists.ValueBuilder;
        var flags = new BooleanArray.Builder();
        for (long id = 0; id < Rows; id++)
        {
            if (id % 17 == 0) tags.AppendNull(); else tags.Append($"tag {id % 5}");
            if (id % 9 == 0) lists.AppendNull();
            else
            {
                lists.Append();
                for (long k = id % 3; k >= 0; k--) items.Append(id + k);
            }
            if (FlagOf(id) is { } flag) flags.Append(flag); else flags.AppendNull();
        }
        using RecordBatch batch = new(schema, [.. Enumerable.Range(0, plain.ColumnCount).Select(plain.Column), tags.Build(), lists.Build(), flags.Build()], Rows);
        writer.Write(batch);
        writer.Complete();
        return path;
    }

    private static bool? FlagOf(long id) => id % 11 == 0 ? null : id % 3 == 0;

    /// <summary>What a batch of the file with more columns holds is what the rows of its numbers ("number": a row's number is its id) hold.</summary>
    private static void CheckMore(RecordBatch batch, string where)
    {
        var number = (Int64Array)batch.Column("number");
        for (int c = 0; c < batch.ColumnCount; c++)
        {
            IArrowArray column = batch.Column(c);
            Assert.True(column.Length == batch.Length, where);
            for (int i = 0; i < batch.Length; i++)
            {
                long id = number.GetValue(i)!.Value;
                object? held = column switch
                {
                    Int64Array a => a.GetValue(i),
                    Int32Array a => a.GetValue(i),
                    BooleanArray a => a.GetValue(i),
                    StringViewArray a => a.GetString(i),
                    StringArray a => a.GetString(i),
                    ListArray a => a.IsNull(i) ? null : string.Join(",", Enumerable.Range(a.ValueOffsets[i], a.GetValueLength(i)).Select(v => ((Int64Array)a.Values).GetValue(v))),
                    _ => throw new InvalidOperationException(column.Data.DataType.Name),
                };
                object? expected = batch.Schema.GetFieldByIndex(c).Name switch
                {
                    "number" or "id" => id,
                    "k" => KeyOf(id),
                    "g" => (int)(id % 10),
                    "s" => id % 7 == 0 ? null : $"row {id} with a text longer than twelve bytes",
                    "tag" => id % 17 == 0 ? null : $"tag {id % 5}",
                    "list" => id % 9 == 0 ? null : string.Join(",", Enumerable.Range(0, (int)(id % 3) + 1).Select(k => id + id % 3 - k)),
                    "flag" => FlagOf(id),
                    var other => throw new InvalidOperationException(other),
                };
                Assert.True(Equals(expected, held), $"{where}: row {id}, column {batch.Schema.GetFieldByIndex(c).Name}: {held ?? "null"}, not {expected ?? "null"}");
            }
        }
    }

    /// <summary>
    /// Beside a filter, the columns of a test that the filter does not read are read after it, for the rows it keeps, and the test is
    /// asked of those rows alone: in every way of reading the columns, with rows selected, nested columns, a test of columns read at
    /// both times, and one of a column that cannot leave rows out as it is decoded. The rows are those the filter and the tests keep,
    /// with their values, whatever is selected; where nothing is selected but columns of the filter and of the tests, the tests have
    /// nothing to save and are not asked, nor are they on several threads where the filter keeps few rows.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void BesideAFilter_ATestsOtherColumns_AreReadForTheRowsTheFilterKeeps(bool pageIndex)
    {
        string path = WriteMore($"later-{pageIndex}.parquet", pageIndex);
        static ScalarExpr Compare(BinaryOp op, string column, LiteralValue value) => ScalarExpr.NewBinary(op, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(value));
        // A filter that keeps a run of rows, one that keeps every tenth row, and one that reads a dictionary.
        (string Name, string Column, ScalarExpr Filter, Func<long, bool> Keeps)[] filters =
        [
            ("id >= 2500", "id", Compare(BinaryOp.GtEq, "id", LiteralValue.NewInt64(2500)), static id => id >= 2500),
            ("g = 3", "g", Compare(BinaryOp.Eq, "g", LiteralValue.NewInt32(3)), static id => id % 10 == 3),
            ("tag = 'tag 2'", "tag", Compare(BinaryOp.Eq, "tag", LiteralValue.NewString("tag 2")), static id => id % 17 != 0 && id % 5 == 2),
        ];
        Kaminari.Sazanami.Rows.RowRanges few = Kaminari.Sazanami.Rows.RowRanges.Of([(1500L, 3000L), (7000L, 1L), (9000L, 1000L)]);
        Kaminari.Sazanami.Rows.RowRanges many = Kaminari.Sazanami.Rows.RowRanges.Of([.. Enumerable.Range(0, Rows / 5).Select(static i => (i * 5L + 1, 3L))]);
        (string, Kaminari.Sazanami.Rows.RowRanges?, Func<long, bool>)[] selections = [("all rows", null, static _ => true), ("few runs", few, static id => id is >= 1500 and < 4500 or 7000 or >= 9000), ("many runs", many, static id => id % 5 is >= 1 and <= 3)];
        int checks = 0;
        foreach (LateMaterialization mode in Enum.GetValues<LateMaterialization>())
        {
            foreach (var (selection, rows, selected) in selections)
            {
                foreach (ChunkReading reading in Enum.GetValues<ChunkReading>())
                {
                    foreach (string[]? columns in (string[]?[])[null, [], ["k"], ["flag", "id", "s"], ["list", "g"], ["tag", "k", "flag"]])
                    {
                        foreach (var (threads, batchSize) in ((int, int)[])[(1, 65_536), (4, 700)])
                        {
                            foreach (var (name, filtered, filter, keeps) in filters)
                            {
                                string where = $"{mode}, {selection}, {reading}, columns {(columns is null ? "all" : string.Join(",", columns))}, {threads} threads, batches of {batchSize}, {name}";
                                ParquetReadOptions options = new() { Filter = filter, FilterRows = true, LateMaterialization = mode, Rows = rows, Reading = reading, Columns = columns, RowIndexColumn = "number", MaxDegreeOfParallelism = threads, BatchSize = batchSize };
                                long passing = Ids().LongCount(id => selected(id) && keeps(id));

                                // A test of one column, and one of a column that is decoded whole (its values are bits).
                                Chosen keys = new(["k"], [Int64Type.Default], static k => k[0] is { } key && key % 10 < 3), flags = new(["flag"], [BooleanType.Default], static f => f[0] != 0);
                                bool asked = Check([keys, flags], id => KeyOf(id) is { } key && key % 10 < 3 && FlagOf(id) != false);
                                Assert.True(keys.Asked == (asked ? passing : 0), $"{where}: asked of {keys.Asked} rows, the filter keeps {passing}");
                                Assert.True(flags.Asked == (asked ? Ids().LongCount(id => selected(id) && keeps(id) && KeyOf(id) is { } key && key % 10 < 3) : 0), where);

                                // A test of two columns: both read later, or one of them the filter's (a dictionary's column as its values).
                                Chosen two = new(["g", "k"], [Int32Type.Default, Int64Type.Default], static k => k[0] != 3 || k[1] is null or > 500);
                                asked = Check([two], static id => id % 10 != 3 || KeyOf(id) is null or > 500);
                                Assert.True(two.Asked == (asked ? passing : 0), where);
                                Chosen spanning = new(["id", "k"], [Int64Type.Default, Int64Type.Default], static k => k[0] % 2 == 0 && k[1] is not null);
                                Texts texts = new("tag", static t => t != "tag 4");
                                asked = Check([spanning, texts], static id => id % 2 == 0 && KeyOf(id) is not null && id % 17 != 0 && id % 5 != 4);
                                Assert.True(spanning.Asked == (asked ? passing : 0), where);

                                // A test that keeps no row, and one that keeps all.
                                Check([new Chosen(["k"], [Int64Type.Default], static _ => false)], static _ => false);
                                Check([new Chosen(["k"], [Int64Type.Default], static _ => true)], static _ => true);

                                // Where every column selected is read for the filter or for a test, nothing is read after the tests: none
                                // is asked, and the rows are the filter's. Returns whether they were asked.
                                bool Check(IRowTest[] tests, Func<long, bool> tested)
                                {
                                    bool asked = columns is null || columns.Any(c => c != filtered && !tests.Any(t => t.Columns.Contains(c)));
                                    // Nor where the filter keeps few of the rows read (every tenth), on more threads than one: reading the tests'
                                    // columns apart is then a pass more that spares the columns after it little.
                                    asked &= threads == 1 || name != "g = 3";
                                    List<long> numbers = [];
                                    using ParquetFile file = ParquetFile.Open(path);
                                    using ParquetReader reader = file.OpenReader(options with { RowTests = tests });
                                    // Read by waiting and by awaiting, in turn.
                                    foreach (RecordBatch batch in (checks++ & 1) == 0 ? reader.ReadBatches() : reader.ReadBatchesAsync().ToBlockingEnumerable())
                                    {
                                        using (batch)
                                        {
                                            Assert.True(batch.Length > 0, where);
                                            CheckMore(batch, where);
                                            var number = (Int64Array)batch.Column("number");
                                            for (int i = 0; i < batch.Length; i++) numbers.Add(number.GetValue(i)!.Value);
                                        }
                                    }
                                    Assert.True(Ids().Where(id => selected(id) && keeps(id) && (!asked || tested(id))).SequenceEqual(numbers), $"{where}: {numbers.Count} rows");
                                    Assert.Equal(numbers.Count, reader.RowsKept);
                                    // Every test set here has a test of a column the filter does not read: read for the rows the filter kept.
                                    Assert.True(reader.TestedUnits > 0 == (asked && passing > 0), $"{where}: the tests' columns were read after the filter in {reader.TestedUnits} row groups");
                                    return asked;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// <summary>Keeps the rows whose string and number <paramref name="keeps"/> says yes to; counts the rows it is asked about.</summary>
    private sealed class Pairs(string text, string number, Func<string?, long?, bool> keeps) : IRowTest
    {
        public long Asked;

        public IReadOnlyList<string> Columns => [text, number];

        public IReadOnlyList<IArrowType> Types => [StringViewType.Default, Int64Type.Default];

        public bool Asks => true;

        public void Keep(ReadOnlySpan<IArrowArray> arrays, int length, Span<ulong> keep)
        {
            var strings = (StringViewArray)arrays[0]; // the values, never their dictionary
            var numbers = (Int64Array)arrays[1];
            for (int i = 0; i < length; i++)
            {
                if ((keep[i >> 6] >> (i & 63) & 1) == 0) continue;
                Interlocked.Increment(ref Asked);
                if (!keeps(strings.IsNull(i) ? null : strings.GetString(i), numbers.GetValue(i))) keep[i >> 6] &= ~(1UL << (i & 63));
            }
        }
    }

    /// <summary>
    /// Beside a filter that keeps few of the rows read (under <see cref="ParquetReader.LateTestsFrom"/>), a row group whose columns
    /// decode side by side goes on without the tests of other columns: their columns are read with the others, the tests asked with the
    /// filter stay asked, and what the filter's columns were decoded as for those tests (strings as values) is delivered all the same.
    /// One thread asks them as ever.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void BesideAFilterThatKeepsFewRows_TheTestsOfOtherColumnsAreAskedOnOneThreadAlone(bool pageIndex)
    {
        string path = WriteMore($"few-{pageIndex}.parquet", pageIndex);
        static ScalarExpr Compare(BinaryOp op, string column, LiteralValue value) => ScalarExpr.NewBinary(op, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(value));
        ScalarExpr fewKeys = Compare(BinaryOp.Lt, "k", LiteralValue.NewInt64(100));
        ScalarExpr tagged = ScalarExpr.NewBinary(BinaryOp.And, Compare(BinaryOp.Eq, "tag", LiteralValue.NewString("tag 2")), Compare(BinaryOp.Lt, "g", LiteralValue.NewInt32(5)));
        static bool Tagged(long id) => id % 17 != 0 && id % 10 == 2;
        Assert.InRange(Ids().Count(static id => KeyOf(id) is < 100), 1, Rows / 8 - 1);
        Assert.InRange(Ids().Count(Tagged), 1, Rows / 8 - 1);
        foreach (LateMaterialization mode in Enum.GetValues<LateMaterialization>())
        {
            foreach (int threads in (int[])[1, 4])
            {
                foreach (string[]? columns in (string[]?[])[null, ["tag", "s"], ["k", "flag", "tag"]])
                {
                    string where = $"{mode}, {threads} threads, columns {(columns is null ? "all" : string.Join(",", columns))}";
                    ParquetReadOptions options = new() { FilterRows = true, LateMaterialization = mode, Columns = columns, RowIndexColumn = "number", MaxDegreeOfParallelism = threads, BatchSize = 700 };

                    // A test of the filter's column, asked with it either way, and one of that column and another, asked after it.
                    Chosen even = new(["k"], [Int64Type.Default], static k => k[0] % 2 == 0);
                    Pairs later = new("tag", "k", static (tag, k) => tag != "tag 4" && k % 3 != 0);
                    List<long> rows = Numbers(options with { Filter = fewKeys, RowTests = [even, later] }, out int tested);
                    Func<long, bool> first = static id => KeyOf(id) is < 100 and var k && k % 2 == 0;
                    Assert.True(Ids().Where(id => first(id) && (threads > 1 || (id % 17 == 0 || id % 5 != 4) && KeyOf(id) % 3 != 0)).SequenceEqual(rows), $"{where}: {rows.Count} rows");
                    Assert.True(even.Asked == Ids().LongCount(static id => KeyOf(id) is < 100), where);
                    Assert.True(later.Asked == (threads > 1 ? 0 : Ids().LongCount(first)), $"{where}: asked of {later.Asked} rows");
                    Assert.True(tested > 0 == (threads == 1), where);

                    // A filter of strings, which it reads as a dictionary where no test reads them too.
                    Pairs strings = new("tag", "k", static (tag, k) => tag == "tag 2" && k is not null);
                    rows = Numbers(options with { Filter = tagged, RowTests = [strings] }, out tested);
                    Assert.True(Ids().Where(id => Tagged(id) && (threads > 1 || KeyOf(id) is not null)).SequenceEqual(rows), $"{where}: {rows.Count} rows");
                    Assert.True(strings.Asked == (threads > 1 ? 0 : Ids().LongCount(Tagged)), where);
                    Assert.True(tested > 0 == (threads == 1), where);

                    List<long> Numbers(ParquetReadOptions read, out int units)
                    {
                        List<long> numbers = [];
                        using ParquetFile file = ParquetFile.Open(path);
                        using ParquetReader reader = file.OpenReader(read);
                        foreach (RecordBatch batch in reader.ReadBatches())
                        {
                            using (batch)
                            {
                                CheckMore(batch, where);
                                var number = (Int64Array)batch.Column("number");
                                for (int i = 0; i < batch.Length; i++) numbers.Add(number.GetValue(i)!.Value);
                            }
                        }
                        units = reader.TestedUnits;
                        return numbers;
                    }
                }
            }
        }
    }

    /// <summary>
    /// The comparisons of decimals are asked behind the filter's other parts, of the rows those keep: always, whatever other tests do
    /// (which fall away beside a filter that keeps few rows), in every way of reading, and whichever columns are selected.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void DecimalsAreComparedBehindTheRestOfTheFilter(bool pageIndex)
    {
        static Int128? D(long id) => id % 11 == 0 ? null : id * 31 % 5000; // hundredths
        Schema schema = new([.. s_schema.FieldsList, new Field("d", new Decimal128Type(15, 2), true)], null);
        string path = Path.Combine(_directory, $"decimals-{pageIndex}.parquet");
        using (ParquetWriter writer = ParquetWriter.Create(path, schema, new ParquetWriteOptions { RowGroupRows = 2000, DataPageRows = 300, PageIndex = pageIndex, Dictionary = false }))
        {
            using RecordBatch plain = Batch(0, Rows);
            var decimals = new Decimal128Array.Builder(new Decimal128Type(15, 2));
            foreach (long id in Ids())
            {
                if (D(id) is { } value) decimals.Append((decimal)value / 100); else decimals.AppendNull();
            }
            using RecordBatch batch = new(schema, [.. plain.Arrays, decimals.Build()], Rows);
            writer.Write(batch);
            writer.Complete();
        }
        static ScalarExpr Compare(BinaryOp op, string column, LiteralValue value) => ScalarExpr.NewBinary(op, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(value));
        static ScalarExpr And(params ScalarExpr[] parts) => parts.Aggregate(static (a, b) => ScalarExpr.NewBinary(BinaryOp.And, a, b));
        // As SQL writes it, the literal cast to the column's type.
        ScalarExpr below = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("d"),
            ScalarExpr.NewCast(ScalarExpr.NewLiteral(LiteralValue.NewDecimal(24m)), LogicalType.NewArrow(new Decimal128Type(15, 2)), true));
        ScalarExpr few = Compare(BinaryOp.Eq, "g", LiteralValue.NewInt32(3)), many = Compare(BinaryOp.NotEq, "g", LiteralValue.NewInt32(3)), odd = Compare(BinaryOp.GtEq, "d", LiteralValue.NewDecimal(1.5m));
        // (A part of a decimal and of another column, which the first part reads or not.)
        ScalarExpr either = ScalarExpr.NewBinary(BinaryOp.Or, below, Compare(BinaryOp.Lt, "k", LiteralValue.NewInt64(500))), eitherG = ScalarExpr.NewBinary(BinaryOp.Or, below, Compare(BinaryOp.Lt, "g", LiteralValue.NewInt32(5)));
        (string Name, ScalarExpr Filter, Func<long, bool> Keeps, bool Staged)[] filters =
        [
            ("few", And(below, few), static id => D(id) < 2400 && id % 10 == 3, true),
            ("many", And(many, below, odd), static id => id % 10 != 3 && D(id) < 2400 && D(id) >= 150, true),
            ("either", And(many, either), static id => id % 10 != 3 && (D(id) < 2400 || KeyOf(id) < 500), true),
            ("eitherG", And(many, eitherG), static id => id % 10 != 3 && (D(id) < 2400 || id % 10 < 5), true),
            ("none", And(many, Compare(BinaryOp.Lt, "d", LiteralValue.NewDecimal(-1m))), static _ => false, false), // (no row group is left)
            ("alone", below, static id => D(id) < 2400, false),
        ];
        foreach (LateMaterialization mode in Enum.GetValues<LateMaterialization>())
        {
            foreach (int threads in (int[])[1, 4])
            {
                foreach (string[]? columns in (string[]?[])[null, ["id"], ["id", "d"], ["d", "g", "s"], ["d"]])
                {
                    foreach (var (name, filter, keeps, staged) in filters)
                    {
                        foreach (bool tested in (bool[])[false, true])
                        {
                            foreach (bool fromEnd in (bool[])[false, true])
                            {
                                string where = $"{name}, {mode}, {threads} threads, columns {(columns is null ? "all" : string.Join(",", columns))}, tested {tested}, from the end {fromEnd}";
                                Chosen even = new(["k"], [Int64Type.Default], static k => k[0] % 2 == 0);
                                using ParquetFile file = ParquetFile.Open(path);
                                using ParquetReader reader = file.OpenReader(new ParquetReadOptions { Filter = filter, FilterRows = true, LateMaterialization = mode, Columns = columns, RowIndexColumn = "number",
                                    MaxDegreeOfParallelism = threads, BatchSize = 700, FromEnd = fromEnd, RowTests = tested ? [even] : [] });
                                List<long> numbers = [];
                                foreach (RecordBatch batch in reader.ReadBatches())
                                {
                                    using (batch)
                                    {
                                        var number = (Int64Array)batch.Column("number");
                                        for (int i = 0; i < batch.Length; i++)
                                        {
                                            long id = number.GetValue(i)!.Value;
                                            numbers.Add(id);
                                            if (batch.Schema.GetFieldIndex("d") >= 0) Assert.Equal(D(id) is { } d ? (decimal)d / 100 : null, ((Decimal128Array)batch.Column("d")).GetValue(i));
                                            if (batch.Schema.GetFieldIndex("id") >= 0) Assert.Equal(id, ((Int64Array)batch.Column("id")).GetValue(i));
                                            if (batch.Schema.GetFieldIndex("s") >= 0) Assert.Equal(id % 7 == 0, batch.Column("s").IsNull(i));
                                        }
                                    }
                                }
                                Assert.True(reader.FiltersExactly, where);
                                if (fromEnd) numbers.Reverse();
                                // The test leaves out what it would, or, not asked, nothing; the filter is whole either way.
                                List<long> whole = [.. Ids().Where(keeps)];
                                Assert.True(whole.SequenceEqual(numbers) || tested && whole.Where(static id => KeyOf(id) is { } k && k % 2 == 0).SequenceEqual(numbers), $"{where}: {numbers.Count} rows of {whole.Count}");
                                if (staged && !tested) Assert.True(reader.TestedUnits > 0, $"{where}: the decimals were read with the rest");
                            }
                        }
                    }
                }
            }
        }
    }

    /// <summary>
    /// Decimals of a small dictionary are tested once an entry, in the filter's first pass, and delivered as the decimals they are: of every physical type,
    /// with nulls and without, in chunks that go on without the dictionary after some pages, in batches that begin anywhere in a page.
    /// </summary>
    [Theory]
    [InlineData(9, false)] // INT32
    [InlineData(15, false)] // INT64
    [InlineData(38, false)] // fixed bytes
    [InlineData(15, true)]
    [InlineData(38, true)]
    public void DecimalsOfASmallDictionaryAreTestedOnceAnEntry(int precision, bool mixed)
    {
        // Hundredths. Mixed: few values, then ones of their own, for which the dictionary has no room.
        static long Value(long id, bool mixed) => mixed && id % 2000 >= 900 ? id - 5000 : id * 7 % 50 - 10;
        Decimal128Type type = new(precision, 2);
        Schema schema = new([new Field("id", Int64Type.Default, false), new Field("d", type, true), new Field("e", type, false), new Field("s", StringType.Default, false)], null);
        string path = Path.Combine(_directory, $"entries-{precision}-{mixed}.parquet");
        using (ParquetWriter writer = ParquetWriter.Create(path, schema, new ParquetWriteOptions { RowGroupRows = 2000, DataPageRows = 300, DictionaryPageBytes = mixed ? 1024 : 1 << 20 }))
        {
            var ids = new Int64Array.Builder();
            var strings = new StringArray.Builder();
            Decimal128Array.Builder d = new(type), e = new(type);
            foreach (long id in Ids())
            {
                ids.Append(id);
                strings.Append($"row {id}");
                if (id % 11 == 0) d.AppendNull(); else d.Append(Value(id, mixed) / 100m);
                e.Append(Value(id + 1, mixed && id % 2000 != 1999) / 100m);
            }
            using RecordBatch batch = new(schema, [ids.Build(), d.Build(), e.Build(), strings.Build()], Rows);
            writer.Write(batch);
            writer.Complete();
        }
        decimal? D(long id) => id % 11 == 0 ? null : Value(id, mixed) / 100m;
        decimal E(long id) => Value(id + 1, mixed && id % 2000 != 1999) / 100m;
        static ScalarExpr Compare(BinaryOp op, string column, LiteralValue value) => ScalarExpr.NewBinary(op, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(value));
        static ScalarExpr Dec(BinaryOp op, string column, decimal value) => Compare(op, column, LiteralValue.NewDecimal(value));
        static ScalarExpr Both(BinaryOp op, ScalarExpr a, ScalarExpr b) => ScalarExpr.NewBinary(op, a, b);
        ScalarExpr between = Both(BinaryOp.And, Dec(BinaryOp.GtEq, "d", 0.05m), Dec(BinaryOp.LtEq, "d", 0.2m));
        (string Name, ScalarExpr Filter, Func<long, bool> Keeps)[] filters =
        [
            ("d", Dec(BinaryOp.Lt, "d", 0.1m), id => D(id) < 0.1m),
            ("between", between, id => D(id) is >= 0.05m and <= 0.2m),
            ("not between", ScalarExpr.NewUnary(UnaryOp.Not, between), id => D(id) is < 0.05m or > 0.2m),
            ("two", Both(BinaryOp.And, between, Dec(BinaryOp.NotEq, "e", 0.12m)), id => D(id) is >= 0.05m and <= 0.2m && E(id) != 0.12m),
            ("beside a number", Both(BinaryOp.And, Compare(BinaryOp.Lt, "id", LiteralValue.NewInt64(7777)), Dec(BinaryOp.Gt, "e", 0.3m)), id => id < 7777 && E(id) > 0.3m),
            ("either null", Both(BinaryOp.Or, ScalarExpr.NewUnary(UnaryOp.IsNull, ScalarExpr.NewColumn("d")), Dec(BinaryOp.Eq, "d", -0.1m)), id => D(id) is null or -0.1m),
        ];
        foreach (LateMaterialization mode in Enum.GetValues<LateMaterialization>())
        {
            foreach (int threads in (int[])[1, 4])
            {
                foreach (string[]? columns in (string[]?[])[null, ["d"], ["e", "s"], ["id"]])
                {
                    foreach (var (name, filter, keeps) in filters)
                    {
                        string where = $"{name}, {mode}, {threads} threads, columns {(columns is null ? "all" : string.Join(",", columns))}";
                        using ParquetFile file = ParquetFile.Open(path);
                        using ParquetReader reader = file.OpenReader(new ParquetReadOptions { Filter = filter, FilterRows = true, LateMaterialization = mode, Columns = columns, RowIndexColumn = "number", MaxDegreeOfParallelism = threads, BatchSize = 700 });
                        List<long> numbers = [];
                        foreach (RecordBatch batch in reader.ReadBatches())
                        {
                            using (batch)
                            {
                                var number = (Int64Array)batch.Column("number");
                                for (int i = 0; i < batch.Length; i++)
                                {
                                    long id = number.GetValue(i)!.Value;
                                    numbers.Add(id);
                                    if (batch.Schema.GetFieldIndex("d") >= 0) Assert.Equal(D(id), ((Decimal128Array)batch.Column("d")).GetValue(i));
                                    if (batch.Schema.GetFieldIndex("e") >= 0) Assert.Equal(E(id), ((Decimal128Array)batch.Column("e")).GetValue(i));
                                    if (batch.Schema.GetFieldIndex("s") >= 0) Assert.Equal($"row {id}", ((StringViewArray)batch.Column("s")).GetString(i));
                                }
                            }
                        }
                        Assert.True(Ids().Where(keeps).SequenceEqual(numbers), $"{where}: {numbers.Count} rows");
                        Assert.True(reader.FixedDictionaries > 0 && reader.TestedUnits == 0, where);
                    }
                }
            }
        }
        // A test of rows of the column is given its values.
        Seen seen = new("d", precision);
        using (ParquetFile file = ParquetFile.Open(path))
        using (ParquetReader reader = file.OpenReader(new ParquetReadOptions { Filter = between, FilterRows = true, Columns = ["d", "s"], RowTests = [seen] }))
        {
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            Assert.Equal(0, reader.FixedDictionaries);
            Assert.True(seen.Asked);
        }
    }

    /// <summary>Keeps every row; fails where its column of decimals comes as anything else.</summary>
    private sealed class Seen(string column, int precision) : IRowTest
    {
        public bool Asked;

        public IReadOnlyList<string> Columns => [column];

        public IReadOnlyList<IArrowType> Types => [new Decimal128Type(precision, 2)];

        public bool Asks => true;

        public void Keep(ReadOnlySpan<IArrowArray> arrays, int length, Span<ulong> keep)
        {
            Assert.IsType<Decimal128Array>(arrays[0]);
            Asked = true;
        }
    }

    /// <summary>A test that fails while it is asked beside a filter fails the read with its own error; the file reads as ever after.</summary>
    [Theory]
    [InlineData("Dense", false)]
    [InlineData("Masked", true)]
    [InlineData("Sparse", false)]
    [InlineData("Auto", true)]
    public void ATestThatFailsBesideAFilter_FailsTheRead(string way, bool awaited)
    {
        LateMaterialization mode = Enum.Parse<LateMaterialization>(way);
        string path = WriteMore($"failing-{mode}.parquet", pageIndex: true);
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(100)));
        foreach (int failAt in (int[])[1, 2, 5])
        {
            // Of a flag (decoded whole, filtered for the test) and a key, in batches asked side by side.
            Chosen failing = new(["flag", "k"], [BooleanType.Default, Int64Type.Default], static _ => true) { FailAt = failAt };
            using ParquetFile file = ParquetFile.Open(path);
            using ParquetReader reader = file.OpenReader(new ParquetReadOptions { Filter = filter, FilterRows = true, LateMaterialization = mode, MaxDegreeOfParallelism = 4, BatchSize = 300, RowTests = [failing] });
            InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(() =>
            {
                foreach (RecordBatch batch in awaited ? reader.ReadBatchesAsync().ToBlockingEnumerable() : reader.ReadBatches()) batch.Dispose();
            });
            Assert.Equal("the test failed", thrown.Message);
        }
        // The file reads as ever after.
        Assert.Equal(Rows - 100, Read(path, new ParquetReadOptions { Filter = filter, FilterRows = true, LateMaterialization = mode }).Ids.Count);
    }

    /// <summary>
    /// Read sparsely, the columns a filter read are not read again where one of them is selected: the other columns are read for the
    /// rows kept, in the filter's batches, and lie beside its own. Rows kept in one run, in many short ones, and in runs with short
    /// gaps between them; batches without a row kept; the pages of the filter's column are read once.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ReadSparsely_TheFiltersColumnsAreNotReadAgain(bool pageIndex)
    {
        string path = WriteMore($"sparse-{pageIndex}.parquet", pageIndex);
        static ScalarExpr Compare(BinaryOp op, string column, long value) => ScalarExpr.NewBinary(op, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(LiteralValue.NewInt64(value)));
        int pages;
        using (ParquetFile file = ParquetFile.Open(path))
        {
            using ParquetReader whole = file.OpenReader(new ParquetReadOptions { Columns = ["k"], MaxDegreeOfParallelism = 1 });
            foreach (RecordBatch batch in whole.ReadBatches()) batch.Dispose();
            pages = whole.PagesRead;
        }
        (string Name, ScalarExpr Filter, Func<long, bool> Keeps, bool Gaps)[] filters =
        [
            ("one run", ScalarExpr.NewBinary(BinaryOp.And, Compare(BinaryOp.GtEq, "id", 2500), Compare(BinaryOp.Lt, "id", 6100)), static id => id is >= 2500 and < 6100, false),
            ("every other key", ScalarExpr.NewBinary(BinaryOp.And, Compare(BinaryOp.GtEq, "k", 0), Compare(BinaryOp.Lt, "k", 500)), static id => KeyOf(id) is < 500, true),
            ("a few keys", Compare(BinaryOp.Lt, "k", 5), static id => KeyOf(id) is < 5, true),
        ];
        foreach (var (name, filter, keeps, gaps) in filters)
        {
            foreach (string[]? columns in (string[]?[])[null, ["k"], ["id", "k", "list"], ["flag", "k", "s"], ["id", "s"], ["list"]])
            {
                foreach (var (threads, batchSize) in ((int, int)[])[(1, 65_536), (4, 700), (1, 64)])
                {
                    string where = $"{name}, columns {(columns is null ? "all" : string.Join(",", columns))}, {threads} threads, batches of {batchSize}";
                    List<long> numbers = [];
                    List<int> lengths = [];
                    using ParquetFile file = ParquetFile.Open(path);
                    using ParquetReader reader = file.OpenReader(new ParquetReadOptions { Filter = filter, FilterRows = true, LateMaterialization = LateMaterialization.Sparse, Columns = columns, RowIndexColumn = "number", MaxDegreeOfParallelism = threads, BatchSize = batchSize });
                    foreach (RecordBatch batch in reader.ReadBatches())
                    {
                        using (batch)
                        {
                            lengths.Add(batch.Length);
                            CheckMore(batch, where);
                            var number = (Int64Array)batch.Column("number");
                            for (int i = 0; i < batch.Length; i++) numbers.Add(number.GetValue(i)!.Value);
                        }
                    }
                    Assert.True(Ids().Where(keeps).SequenceEqual(numbers), $"{where}: {numbers.Count} rows");
                    Assert.Equal(Ids().Where(keeps).Select(static id => id / 2000).Distinct().Count(), reader.SparseUnits); // the row groups with such a row
                    bool reuses = columns is null || columns.Contains(name == "one run" ? "id" : "k");
                    // The batches tell which way was taken (where no page is left out, the filter reads every row of a row group in
                    // batches of the size): the rows kept of each of the filter's batches, or, nothing reused, of a row group in full ones.
                    if (!pageIndex)
                    {
                        IEnumerable<int> expected = Enumerable.Range(0, Rows / 2000).SelectMany(g => reuses
                            ? Enumerable.Range(0, (2000 + batchSize - 1) / batchSize).Select(b => Ids(g * 2000L + b * batchSize, Math.Min(batchSize, 2000 - b * batchSize)).Count(keeps))
                            : Ids(g * 2000L, 2000).Where(keeps).Chunk(batchSize).Select(static c => c.Length)).Where(static n => n > 0);
                        Assert.True(expected.SequenceEqual(lengths), $"{where}: batches of {string.Join(",", lengths.Take(12))} rows");
                    }
                    // Many runs for their rows are read with the short gaps between them, where the filter's columns are reused.
                    if (reuses) Assert.True(reader.ScatteredUnits > 0 == gaps, $"{where}: {reader.ScatteredUnits} row groups read with gaps");
                    // The filter's column alone: each of its pages once at most (those the page index leaves out, never).
                    if (columns is ["k"] && name != "one run") Assert.True(reader.PagesRead <= pages && (name != "every other key" || reader.PagesRead == pages), $"{where}: {reader.PagesRead} pages read, the column has {pages}");
                }
            }
        }
    }

    /// <summary>
    /// Read by ranges in the filter's batches, the pages without a row kept are passed over where the index tells them: of each
    /// column read after the filter, every page that holds none of the few rows kept and lies before one that does.
    /// </summary>
    [Fact]
    public void ReadSparsely_BesideTheFiltersColumns_ThePagesWithoutARowKeptArePassedOver()
    {
        string path = WriteMore("sparse-pages.parquet", pageIndex: true);
        static bool Keeps(long id) => KeyOf(id) is < 5;
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("k"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(5)));
        int Skipped(string[] columns)
        {
            using ParquetFile file = ParquetFile.Open(path);
            using ParquetReader reader = file.OpenReader(new ParquetReadOptions { Filter = filter, FilterRows = true, LateMaterialization = LateMaterialization.Sparse, Columns = columns, MaxDegreeOfParallelism = 1 });
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            return reader.PagesSkipped;
        }
        // The pages (300 rows; 7 in a row group of 2000) without such a row that lie before one with such a row: those after the last
        // row kept are not come to at all.
        int passed = Enumerable.Range(0, Rows / 2000).Sum(g => Enumerable.Range(0, 7).Count(p =>
            !Ids(g * 2000L + p * 300, Math.Min(300, 2000 - p * 300)).Any(Keeps) && Ids(g * 2000L + (p + 1) * 300, Math.Max(0, 2000 - (p + 1) * 300)).Any(Keeps)));
        Assert.True(passed > 0, "no page to pass over");
        Assert.Equal(2 * passed, Skipped(["flag", "k", "s"]) - Skipped(["k"]));
    }

    /// <summary>
    /// With rows selected (few runs, and many: a deletion vector's), the rows numbered, a nested column selected, chunks fetched, and a
    /// string column that the filter reads as a dictionary and a test as values: the rows are those selected that filter and test keep.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ATest_GoesWithRowsSelected_RowNumbers_NestedColumns_AndFetchedChunks(bool pageIndex)
    {
        string path = WriteMore($"more-{pageIndex}.parquet", pageIndex);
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
                        // (Where no other column is selected than the filter's and the test's, it has nothing to save and is not asked.)
                        bool others = columns is not ["id"];
                        Delivery both = Read(path, options with { Filter = filter, RowTests = [beside] });
                        Assert.True(Ids().Where(id => id >= 2500 && (!others || KeyOf(id) is null)).SequenceEqual(both.Ids), where);
                        Assert.Equal(others ? Rows - 2500 : 0, beside.Asked);

                        // Two tests, one of two columns: each asked of what the one before left.
                        Chosen first = new(["g", "k"], [Int32Type.Default, Int64Type.Default], static k => k[0] < 5 && k[1] is not null), second = new(["id"], [Int64Type.Default], static k => k[0] % 3 == 0);
                        Delivery two = Read(path, options with { RowTests = [first, second] });
                        Assert.True(Ids().Where(id => !others || id % 10 < 5 && KeyOf(id) is not null && id % 3 == 0).SequenceEqual(two.Ids), where);
                        Assert.Equal(others ? Ids().LongCount(static id => id % 10 < 5 && KeyOf(id) is not null) : 0, second.Asked);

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
        Delivery filtered = Read(path, options with { Filter = filter, RowTests = [beside] });
        Assert.True(Ids(2000, 3000).SequenceEqual(filtered.Ids));
        // Its column was read after the filter for the one row group it was asked of; in the others as any column selected.
        Assert.Equal((1, 1), (beside.Calls, filtered.Tested));
        // And one of the filter's own column, asked with it, is asked no more either, beside another that still is.
        Chosen own = new(["id"], [Int64Type.Default], static _ => false) { OffAfter = 1 }, still = new(["id"], [Int64Type.Default], static _ => true);
        Assert.True(Ids(2000, 3000).SequenceEqual(Read(path, options with { Filter = filter, RowTests = [own, still] }).Ids));
        Assert.Equal((1, 3000), (own.Calls, still.Asked));
    }

    /// <summary>
    /// A test saves what is read after it. Where every column selected is one a test reads, or the filter, there is nothing: no test is
    /// asked (it would do the search of whoever handed it in, who does it again), and without a filter the file is read as without one.
    /// </summary>
    /// <summary>A test that leaves nearly no row is asked before a filter of numbers, of every row of the row groups the filter's statistics leave.</summary>
    [Fact]
    public void ATestThatComesFirst_IsAskedBeforeAFilterOfNumbers()
    {
        string path = Write("first.parquet", pageIndex: false);
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(5000)));
        foreach (bool first in (bool[])[true, false])
        {
            Chosen key = new(["k"], [Int64Type.Default], static k => k[0] is < 300) { ComesFirst = first };
            Delivery read = Read(path, new ParquetReadOptions { Filter = filter, FilterRows = true, MaxDegreeOfParallelism = 1, RowTests = [key] });
            Assert.Equal(Enumerable.Range(5000, 5000).Select(static i => (long)i).Where(static id => KeyOf(id) is < 300), read.Ids);
            Assert.Equal(first ? 6000 : 5000, key.Asked);
        }
    }

    /// <summary>
    /// The part of a filter by the column that leaves few rows, as the statistics have it, comes before its other parts: their columns are read for the rows
    /// left. Parts that leave most rows are asked all at once.
    /// </summary>
    [Theory]
    [InlineData(100, 149, true)]
    [InlineData(100, 899, false)]
    public void ThePartOfAFilterThatLeavesFewRows_IsAskedFirst(long from, long to, bool split)
    {
        string path = Write($"few-{from}-{to}.parquet", pageIndex: false);
        ScalarExpr filter = And(And(Compare(BinaryOp.GtEq, "g", 1), Compare(BinaryOp.GtEq, "k", from)), And(Compare(BinaryOp.LtEq, "k", to), Compare(BinaryOp.Lt, "id", 9000)));
        Delivery read = Read(path, new ParquetReadOptions { Filter = filter, FilterRows = true, MaxDegreeOfParallelism = 1 });
        Assert.Equal(Ids().Where(id => id % 10 >= 1 && id < 9000 && KeyOf(id) >= from && KeyOf(id) <= to), read.Ids);
        Assert.Equal(split, read.Tested > 0);

        static ScalarExpr And(ScalarExpr a, ScalarExpr b) => ScalarExpr.NewBinary(BinaryOp.And, a, b);
        static ScalarExpr Compare(BinaryOp op, string column, long value) => ScalarExpr.NewBinary(op, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(LiteralValue.NewInt64(value)));
    }

    /// <summary>
    /// Whole numbers looked up in a list are tested once an entry of their dictionary, and delivered as values all the same; compared with a range, or with few numbers,
    /// they are read as values. With nulls, and a list that leaves them out or takes all others.
    /// </summary>
    [Fact]
    public void WholeNumbersOfALongList_AreTestedOnceAnEntry()
    {
        static long? Key(long id) => id % 13 == 0 ? null : id * 7 % 50;
        string path = Path.Combine(_directory, "lists.parquet");
        using (ParquetWriter writer = ParquetWriter.Create(path, s_schema, new ParquetWriteOptions { RowGroupRows = 2000, DataPageRows = 300 }))
        using (RecordBatch batch = Batch(0, Rows, Key))
        {
            writer.Write(batch);
            writer.Complete();
        }
        long[] wanted = [.. Enumerable.Range(0, 50).Where(static k => k % 4 == 2).Select(static k => (long)k)];
        foreach (string[] columns in (string[][])[["id", "k"], ["id"]])
        {
            foreach (var (values, negated, entries) in ((long[], bool, bool)[])[(wanted, false, true), (wanted, true, true), ([3, 5, 40], false, false)])
            {
                ScalarExpr filter = ScalarExpr.NewInList(ScalarExpr.NewColumn("k"), InListSource.NewLiterals(Microsoft.FSharp.Collections.ListModule.OfArray<LiteralValue>([.. values.Select(LiteralValue.NewInt64)])), negated, false);
                using ParquetFile file = ParquetFile.Open(path);
                using ParquetReader reader = file.OpenReader(new ParquetReadOptions { Filter = filter, FilterRows = true, Columns = columns, MaxDegreeOfParallelism = 1 });
                List<long> ids = [];
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    using (batch)
                    {
                        var id = (Int64Array)batch.Column("id");
                        for (int i = 0; i < batch.Length; i++)
                        {
                            ids.Add(id.GetValue(i)!.Value);
                            if (columns.Length > 1) Assert.Equal(Key(ids[^1]), ((Int64Array)batch.Column("k")).GetValue(i));
                        }
                    }
                }
                Assert.Equal(Ids().Where(id => Key(id) is { } key && values.Contains(key) != negated), ids);
                Assert.Equal(entries, reader.FixedDictionaries > 0);
            }
        }
    }

    /// <summary>The share of a column's values from 1 to 100 that the tests of it leave: ranges meet, a list counts its values, what says nothing of either leaves all.</summary>
    [Fact]
    public void TheShareOfAColumnsValuesAFilterAsksFor()
    {
        ScalarExpr k = ScalarExpr.NewColumn("k");
        Assert.Equal(0.1, Share(Binary(BinaryOp.Gt, k, 20), Binary(BinaryOp.LtEq, k, 30)), 12);
        Assert.Equal(0.2, Share(ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewLiteral(LiteralValue.NewInt64(20)), k)), 12);
        Assert.Equal(0.01, Share(Binary(BinaryOp.Eq, k, 7)), 12);
        Assert.Equal(0, Share(Binary(BinaryOp.Gt, k, 500)), 12);
        Assert.Equal(1, Share(Binary(BinaryOp.NotEq, k, 7), ScalarExpr.NewUnary(UnaryOp.IsNotNull, k)), 12);
        Assert.Equal(0.02, Share(ScalarExpr.NewInList(k, InListSource.NewLiterals(Microsoft.FSharp.Collections.ListModule.OfArray<LiteralValue>([LiteralValue.NewInt64(3), LiteralValue.NewInt64(90)])), false, false)), 12);
        DateOnly day = new(2001, 12, 1);
        long first = day.DayNumber - new DateOnly(1970, 1, 1).DayNumber;
        Assert.Equal(0.1, FilterShare.Of([ScalarExpr.NewBinary(BinaryOp.Lt, k, ScalarExpr.NewLiteral(LiteralValue.NewDate(day.AddDays(1))))], Date32Type.Default, (first, first + 9)), 12);

        static ScalarExpr Binary(BinaryOp op, ScalarExpr column, long value) => ScalarExpr.NewBinary(op, column, ScalarExpr.NewLiteral(LiteralValue.NewInt64(value)));
        static double Share(params ScalarExpr[] conjuncts) => FilterShare.Of(conjuncts, Int64Type.Default, (1, 100));
    }

    [Fact]
    public void WhereNothingIsReadAfterATest_ItIsNotAsked()
    {
        string path = Write("nothing-after.parquet", pageIndex: true);
        ParquetReadOptions options = new() { FilterRows = true, MaxDegreeOfParallelism = 1 };
        Chosen key = new(["k"], [Int64Type.Default], static _ => false), group = new(["g"], [Int32Type.Default], static _ => false);
        Delivery all = Read(path, options with { Columns = ["id", "k"], RowTests = [key, new Chosen(["id"], [Int64Type.Default], static _ => false)] });
        Assert.True(Ids().SequenceEqual(all.Ids));
        Assert.Equal((0, 0, 0, 0), (key.Calls, all.Dense, all.Sparse, all.Masked));
        // Beside a filter: its rows, and no column read for the test alone.
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("id"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(5000)));
        Delivery filtered = Read(path, options with { Filter = filter, Columns = ["id", "k"], RowTests = [key, group] });
        Assert.True(Ids(0, 5000).SequenceEqual(filtered.Ids));
        Assert.Equal((0, 0, 0), (key.Calls, group.Calls, filtered.Tested));
        // A test of the filter's column beside them is asked with the filter: the other's column is read after it.
        Chosen third = new(["id"], [Int64Type.Default], static id => id[0] % 3 == 0);
        Delivery thirds = Read(path, options with { Filter = filter, Columns = ["id", "k"], RowTests = [third, key] });
        Assert.True(Ids(0, 5000).Where(static id => id % 3 == 0).SequenceEqual(thirds.Ids));
        Assert.Equal((5000, 0, 0), (third.Asked, key.Calls, thirds.Tested));
        // One column more, and they are asked.
        Assert.Empty(Read(path, options with { Filter = filter, Columns = ["id", "k", "s"], RowTests = [key, group] }).Ids);
        Assert.True(key.Calls > 0);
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
