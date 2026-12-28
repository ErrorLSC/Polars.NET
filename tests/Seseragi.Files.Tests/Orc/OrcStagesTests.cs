using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Orc;
using Microsoft.FSharp.Collections;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Rows filtered as their columns are decoded, stage by stage: the rows are those that filtering every row read gives, whichever share of them is kept and wherever they lie,
/// of columns of every type; groups without one are passed over; tests handed in beside the filter leave out what they say.
/// </summary>
public sealed class OrcStagesTests
{
    private const int Count = 12_000, Stride = 100;

    private static readonly Schema s_schema = new([
        new("id", Int32Type.Default, false), new("key", Int64Type.Default, true), new("x", DoubleType.Default, true), new("m", new Decimal128Type(12, 2), true),
        new("day", Date32Type.Default, true), new("at", new TimestampType(TimeUnit.Microsecond, (string?)null), true), new("word", StringType.Default, true),
        new("text", StringType.Default, true), new("flag", BooleanType.Default, true), new("list", new ListType(Int32Type.Default), true),
    ], null);

    /// <summary>A row's values that the filters read: null where the column is.</summary>
    private static (int Id, long? Key, decimal? M, string? Word) Values(int i) => (i, i % 11 == 0 ? null : (long)i * 7919 % 1000, i % 13 == 0 ? null : i % 500 * 0.25m, i % 17 == 0 ? null : $"w{i % 23}");

    private static readonly Lazy<RecordBatch> s_table = new(static () =>
    {
        var id = new Int32Array.Builder(); var key = new Int64Array.Builder(); var x = new DoubleArray.Builder(); var m = new Decimal128Array.Builder(new Decimal128Type(12, 2));
        var day = new Date32Array.Builder(); var at = new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, (string?)null));
        var word = new StringArray.Builder(); var text = new StringArray.Builder(); var flag = new BooleanArray.Builder(); var list = new ListArray.Builder(Int32Type.Default);
        var items = (Int32Array.Builder)list.ValueBuilder;
        for (int i = 0; i < Count; i++)
        {
            var v = Values(i);
            id.Append(i); key.Append(v.Key); x.Append(i % 5 == 0 ? null : i * 0.5); flag.Append(i % 3 == 0);
            if (v.M is { } some) m.Append(some); else m.AppendNull();
            if (i % 7 == 0) day.AppendNull(); else day.Append(new DateTime(2020, 1, 1).AddDays(i % 900));
            if (i % 19 == 0) at.AppendNull(); else at.Append(new DateTimeOffset(2021, 1, 1, 0, 0, 0, TimeSpan.Zero).AddSeconds(i * 61).AddMicroseconds(i));
            if (v.Word is { } w) word.Append(w); else word.AppendNull();
            // (Text that is never the same is written as it is, words as a dictionary; short ones and some beyond what a view holds.)
            if (i % 29 == 0) text.AppendNull(); else text.Append(i % 4 == 0 ? $"t{i}" : $"some longer text of row {i * 31}");
            if (i % 6 == 0) list.AppendNull();
            else
            {
                list.Append();
                for (int k = 0; k < i % 4; k++) items.Append(i + k);
            }
        }
        return new(s_schema, [id.Build(), key.Build(), x.Build(), m.Build(), day.Build(), at.Build(), word.Build(), text.Build(), flag.Build(), list.Build()], Count);
    });

    private static byte[] File(OrcCompression compression)
    {
        using var stream = new MemoryStream();
        using (OrcWriter writer = OrcWriter.Create(stream, s_schema, new() { Compression = compression, RowIndexStride = Stride, StripeBytes = 200_000, CompressionBlockSize = 4096, LeaveOpen = true }))
        {
            // Two stripes at least.
            writer.Write(s_table.Value);
            writer.Complete();
        }
        return stream.ToArray();
    }

    private static ScalarExpr C(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Op(BinaryOp op, string column, LiteralValue value) => ScalarExpr.NewBinary(op, C(column), ScalarExpr.NewLiteral(value));

    private static ScalarExpr And(params ScalarExpr[] parts) => parts.Aggregate(static (a, b) => ScalarExpr.NewBinary(BinaryOp.And, a, b));

    private static readonly ScalarExpr s_few = Op(BinaryOp.Eq, "key", LiteralValue.NewInt64(7)), s_some = Op(BinaryOp.Lt, "key", LiteralValue.NewInt64(300)), s_most = Op(BinaryOp.Lt, "key", LiteralValue.NewInt64(990)),
        s_dear = Op(BinaryOp.Lt, "m", LiteralValue.NewDecimal(60m)), s_word = Op(BinaryOp.Eq, "word", LiteralValue.NewString("w5")),
        // Computed: no statistics rule a group out by it.
        s_rows = ScalarExpr.NewInList(C("id"), InListSource.NewLiterals(ListModule.OfSeq(((int[])[3, 4, 1250, 1251, 1399, 7000, 11_999]).Select(LiteralValue.NewInt32))), false, false);

    /// <summary>The filters, each with what it keeps.</summary>
    private static readonly Dictionary<string, (ScalarExpr? Filter, Func<int, bool> Keeps)> s_filters = new()
    {
        ["few"] = (s_few, static i => Values(i).Key == 7),
        ["some"] = (s_some, static i => Values(i).Key < 300),
        ["most"] = (s_most, static i => Values(i).Key < 990),
        ["none"] = (And(s_few, Op(BinaryOp.Eq, "word", LiteralValue.NewString("w99"))), static _ => false),
        ["by id"] = (s_rows, static i => i is 3 or 4 or 1250 or 1251 or 1399 or 7000 or 11_999),
        ["three stages"] = (And(s_word, s_dear, s_some), static i => Values(i) is { Key: < 300, M: < 60, Word: "w5" }),
        ["most, then some"] = (And(s_dear, s_most, s_word), static i => Values(i) is { Key: < 990, M: < 60, Word: "w5" }),
        ["most, then most"] = (And(Op(BinaryOp.Lt, "m", LiteralValue.NewDecimal(120m)), s_most), static i => Values(i) is { Key: < 990, M: < 120 }),
        ["across columns"] = (ScalarExpr.NewBinary(BinaryOp.Or, s_few, s_word), static i => Values(i).Key == 7 || Values(i).Word == "w5"),
        ["all"] = (null, static _ => true),
    };

    public static TheoryData<string, OrcCompression> Filters
    {
        get
        {
            TheoryData<string, OrcCompression> data = [];
            foreach (string filter in s_filters.Keys)
            {
                data.Add(filter, OrcCompression.None);
                data.Add(filter, OrcCompression.Zstd);
            }
            return data;
        }
    }

    private static readonly string[][] s_columns = [[.. s_schema.FieldsList.Select(static f => f.Name)], ["text"], ["id", "word"], ["key", "m", "word"], ["list", "flag", "x"]];

    [Theory]
    [MemberData(nameof(Filters))]
    public void TheRowsKept_AreThoseOfAFilterBehindTheRead(string name, OrcCompression compression)
    {
        var (filter, keeps) = s_filters[name];
        byte[] bytes = File(compression);
        var store = new MemoryFileStore();
        store.Add("a.orc", bytes);
        RowRanges selected = RowRanges.FromIndices([.. Enumerable.Range(0, Count).Where(static i => i % 3 != 1 && i / 500 % 4 != 2).Select(static i => (long)i)]);
        foreach (bool views in (bool[])[false, true])
        {
            var types = new Schema([.. s_schema.FieldsList.Select(f => views && f.DataType is StringType ? new Field(f.Name, StringViewType.Default, true) : f)], null);
            foreach (RowRanges? rows in (RowRanges?[])[null, selected])
            {
                using OrcDataset dataset = OrcDataset.Open([new OrcDatasetFile("a.orc", Rows: rows)], new OrcDatasetOptions { Store = store, Schema = types });
                foreach (string[] columns in s_columns)
                {
                    string[] all = Rows(dataset, new() { Columns = columns, RowIndexColumn = "_row", MaxDegreeOfParallelism = 1 });
                    foreach (Marks? test in (Marks?[])[null, new Marks("key", static k => k % 4 == 1), new Marks("id", static i => i is > 5000 and < 5100 or 7000)])
                    {
                        string[] expected = [.. all.Where(line => int.Parse(line.Split(" | ")[0]) is var i && keeps(i) && (test is null || test.Keeps(i)))];
                        foreach (int threads in (int[])[1, 4])
                        {
                            var options = new OrcReadOptions { Columns = columns, RowIndexColumn = "_row", Filter = filter, FilterRows = true, RowTests = test is null ? [] : [test], MaxDegreeOfParallelism = threads, SliceRows = 700 };
                            string[] read = Rows(dataset, options);
                            // Where nothing is left to decode behind it a test need not be asked.
                            if (test is not null && read.Length != expected.Length) Assert.True(columns.All(c => c == test.Columns[0] || filter is not null && ScalarExprOps.collectColumns(filter).Contains(c)));
                            Assert.Equal(test is null ? expected : [.. expected.Intersect(read)], test is null ? read : [.. read.Intersect(expected)]);
                            Assert.All(read, line => Assert.True(keeps(int.Parse(line.Split(" | ")[0]))));
                        }
                    }
                }
            }
        }
    }

    private static string[] Rows(OrcDataset dataset, OrcReadOptions options)
    {
        using OrcDatasetReader reader = dataset.OpenReader(options);
        return [.. ArrowRender.Rows(reader.ReadBatches())];
    }

    /// <summary>A test of a column of whole numbers, as a join makes one: it leaves out nulls.</summary>
    private sealed class Marks(string column, Func<long, bool> kept) : IRowTest
    {
        public int Asked;

        public bool Stopped { get; init; }

        public IReadOnlyList<string> Columns { get; } = [column];

        public IReadOnlyList<IArrowType> Types { get; } = [s_schema.GetFieldByName(column).DataType];

        public bool Asks => !Stopped;

        public bool Keeps(int i) => (column == "id" ? i : Values(i).Key) is { } value && kept(value);

        public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep)
        {
            Interlocked.Add(ref Asked, length);
            for (int i = 0; i < length; i++)
            {
                long? value = columns[0] is Int32Array ints ? ints.GetValue(i) : ((Int64Array)columns[0]).GetValue(i);
                if (value is not { } some || !kept(some)) keep[i >> 6] &= ~(1UL << (i & 63));
            }
        }
    }

    [Fact]
    public void GroupsWithoutARowLeft_ArePassedOver_AndATestIsAskedOnlyOfTheRowsLeft()
    {
        using OrcFile file = OrcFile.Open(File(OrcCompression.Zlib));
        using (OrcReader reader = file.OpenReader(new() { Columns = ["text"], Filter = s_rows, FilterRows = true, PruneRowGroups = false }))
        {
            Assert.Equal(7, reader.ReadBatches().Sum(static b => b.Length));
            Assert.True(reader.GroupsPassedOver > 50, $"{reader.GroupsPassedOver}");
        }
        var test = new Marks("id", static i => i < 6000);
        using (OrcReader reader = file.OpenReader(new() { Columns = ["text"], Filter = s_some, FilterRows = true, RowTests = [test] }))
        {
            Assert.Equal(Enumerable.Range(0, 6000).Count(static i => Values(i).Key < 300), reader.ReadBatches().Sum(static b => b.Length));
            Assert.Equal(Enumerable.Range(0, Count).Count(static i => Values(i).Key < 300), test.Asked);
        }
        // One of another type than the file's, of a column it does not hold, or that asks no longer, is not asked.
        foreach (IRowTest other in (IRowTest[])[new Marks("id", static _ => false) { Stopped = true }, new Other("id", Int64Type.Default), new Other("none", Int32Type.Default)])
        {
            using OrcReader reader = file.OpenReader(new() { Columns = ["text"], FilterRows = true, RowTests = [other] });
            Assert.Equal(Count, reader.ReadBatches().Sum(static b => b.Length));
        }
    }

    private sealed class Other(string column, IArrowType type) : IRowTest
    {
        public IReadOnlyList<string> Columns => [column];

        public IReadOnlyList<IArrowType> Types => [type];

        public bool Asks => true;

        public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep) => Assert.Fail("asked");
    }

    [Fact]
    public void AStripeThatIsDamagedBehindTheFilter_FailsWhereItsRowsAreRead()
    {
        byte[] bytes = File(OrcCompression.None);
        // The text of a row in the middle of the file is overwritten with lengths that lead nowhere: the bytes of the lengths themselves are hard to find, so its data is cut short.
        using OrcFile whole = OrcFile.Open(bytes);
        OrcStripeInfo first = whole.Footer.Stripes[0];
        using OrcFile cut = OrcFile.Open(Damaged(bytes, (int)(first.Offset + first.IndexLength), (int)first.DataLength));
        using OrcReader reader = cut.OpenReader(new() { Filter = s_some, FilterRows = true });
        Assert.ThrowsAny<FormatException>(() => reader.ReadBatches().Sum(static b => b.Length));

        static byte[] Damaged(byte[] bytes, int start, int length)
        {
            byte[] copy = [.. bytes];
            copy.AsSpan(start, length).Fill(0xFF);
            return copy;
        }
    }
}
