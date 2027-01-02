using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Parquet;

namespace Inazuma.Tests;

/// <summary>
/// Decimals of 32 and 64 bits, which are fixed-size binaries to Arrow: a table gives them in 128 bits, as columns and inside lists and structs, from memory
/// and from files, and every query on them is one of decimals.
/// </summary>
public sealed class NarrowDecimalTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("inazuma-narrow-decimals").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    // Hundredths; b's first is null.
    private static readonly long[] A = [256, 1, -5, 1], B = [0, 256, 3, 1];

    private static ArrayData Column(IArrowType type, long[] values, bool firstIsNull = false)
    {
        byte[] bytes = type switch
        {
            Decimal32Type => [.. MemoryMarshal.AsBytes<int>([.. values.Select(static v => (int)v)])],
            Decimal64Type => [.. MemoryMarshal.AsBytes<long>(values)],
            _ => [.. MemoryMarshal.AsBytes<Int128>([.. values.Select(static v => (Int128)v)])],
        };
        return new(type, values.Length, firstIsNull ? 1 : 0, 0, [firstIsNull ? new ArrowBuffer((byte[])[0b1111_1110]) : ArrowBuffer.Empty, new ArrowBuffer(bytes)]);
    }

    // a and b, a list of each row's two (a's then b's), and a struct of a and a number.
    private static RecordBatch Batch(IArrowType type)
    {
        ArrayData a = Column(type, A), b = Column(type, B, firstIsNull: true), items = Column(type, [.. A.Zip(B).SelectMany(static r => (long[])[r.First, r.Second])]);
        ListType list = new(new Field("item", type, true));
        StructType both = new([new Field("d", type, true), new Field("n", Int64Type.Default, false)]);
        Schema schema = new([new Field("a", type, false), new Field("b", type, true), new Field("l", list, false), new Field("s", both, false)], null);
        ArrayData[] columns =
        [
            a, b, new(list, 4, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer((byte[])[.. MemoryMarshal.AsBytes<int>([0, 2, 4, 6, 8])])], [items]),
            new(both, 4, 0, 0, [ArrowBuffer.Empty], [Column(type, A), new ArrayData(Int64Type.Default, 4, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer((byte[])[.. MemoryMarshal.AsBytes<long>([10, 20, 30, 40])])])]),
        ];
        return new(schema, columns.Select(ArrowArrayFactory.BuildArray), 4);
    }

    private static List<string> Rows(IBatchSource source, string sql, EngineOptions? options = null)
    {
        Kaminari.Samidare.Sql.SqlCatalog catalog = new();
        catalog.Register("t", source);
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        using IBatchStream stream = CompiledQuery.Create(plan, sources, options ?? new EngineOptions(Threads: 2), inOrder).Execute();
        List<string> rows = [];
        while (stream.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++) rows.Add(string.Join(" ", Enumerable.Range(0, batch.ColumnCount).Select(c => $"{batch.Column(c).Data.DataType.Name}:{Text(batch.Column(c), i)}")));
            }
        }
        return rows;

        static string Text(IArrowArray array, int i) => array.IsNull(i) ? "null" : array switch
        {
            Decimal128Array d => $"{d.GetValue(i)}/{((Decimal128Type)d.Data.DataType).Scale}",
            Int64Array n => $"{n.GetValue(i)}",
            BooleanArray b => $"{b.GetValue(i)}",
            ListArray l => $"[{string.Join(",", Enumerable.Range(l.ValueOffsets[i], l.GetValueLength(i)).Select(k => Text(l.Values, k)))}]",
            StructArray s => $"({string.Join(",", s.Fields.Select(f => Text(f, i)))})",
            _ => throw new NotSupportedException(array.Data.DataType.Name),
        };
    }

    // A table that gives them as they are.
    private sealed class Unwidened(MemoryBatchSource rows, Schema schema) : IBatchSource
    {
        public string Name => rows.Name;

        public Kaminari.Samidare.IR.LogicalSchema Schema { get; } = new(Microsoft.FSharp.Collections.ListModule.OfSeq(schema.FieldsList.Select(static f =>
            new Kaminari.Samidare.IR.LogicalField(f.Name, Kaminari.Samidare.IR.LogicalType.NewArrow(f.DataType), f.IsNullable))));

        public IBatchStream Open(IReadOnlyList<int> columns) => rows.Open(columns);
    }

    [Fact]
    public void ATableThatGivesThemAsTheyAreIsRefusedByName()
    {
        using RecordBatch narrow = Batch(new Decimal64Type(18, 2));
        Unwidened table = new(new MemoryBatchSource("t", narrow.Schema, [narrow]), narrow.Schema);
        Assert.Contains("'a' of type Decimal64(18, 2)", Assert.Throws<UnsupportedPlanException>(() => Rows(table, "SELECT a FROM t")).Message);
        Assert.Contains("'l'", Assert.Throws<UnsupportedPlanException>(() => Rows(table, "SELECT l FROM t")).Message);
    }

    public static TheoryData<int, string> Tables
    {
        get
        {
            TheoryData<int, string> data = [];
            foreach (int bits in (int[])[32, 64])
            {
                foreach (string from in (string[])["memory", "ipc", "parquet"]) data.Add(bits, from);
            }
            return data;
        }
    }

    [Theory]
    [MemberData(nameof(Tables))]
    public void EveryQueryIsThatOfDecimalsOf128Bits(int bits, string from)
    {
        IArrowType type = bits == 32 ? new Decimal32Type(9, 2) : new Decimal64Type(18, 2);
        using RecordBatch narrow = Batch(type), wide = Batch(bits == 32 ? new Decimal128Type(9, 2) : new Decimal128Type(18, 2));
        MemoryBatchSource expected = new("t", wide.Schema, [wide]);
        string path = Path.Combine(_directory, "t." + from);
        IBatchSource table;
        switch (from)
        {
            case "ipc":
                IpcWriter.Write(path, narrow.Schema, [narrow]);
                table = ReaderBatchSource.Of("t", IpcDataset.Open(path));
                break;
            case "parquet": // read in the types of a given schema, as the files' own are wide
                ParquetWriter.Write(path, narrow.Schema, [narrow]);
                table = new ParquetBatchSource("t", ParquetDataset.Open(path, new ParquetDatasetOptions { Schema = narrow.Schema }));
                break;
            default:
                table = new MemoryBatchSource("t", narrow.Schema, [narrow]);
                break;
        }
        foreach (string sql in (string[])["SELECT * FROM t", "SELECT a, b FROM t WHERE a < b", "SELECT a FROM t WHERE a < 1.5", "SELECT a FROM t WHERE a = 0.01", "SELECT a FROM t WHERE a IN (2.56, -0.05)",
            "SELECT b FROM t WHERE b IS NOT NULL AND a > -1", "SELECT min(a), max(a), sum(a), min(b), count(b) FROM t", "SELECT a FROM t ORDER BY a", "SELECT b FROM t ORDER BY b DESC NULLS LAST LIMIT 2",
            "SELECT a, count(*) FROM t GROUP BY a ORDER BY a", "SELECT x.a, y.b FROM t x JOIN t y ON x.a = y.b ORDER BY x.a, y.b", "SELECT a + b, a * 2 FROM t", "SELECT s.d FROM t WHERE s.n > 15", "SELECT l FROM t WHERE a > 0",
            "SELECT DISTINCT a FROM t ORDER BY a"])
        {
            List<string> want = Rows(expected, sql), got = Rows(table, sql);
            Assert.True(want.Count > 0 && want.SequenceEqual(got), $"{from}, {sql}:\n{string.Join("\n", got)}\nnot\n{string.Join("\n", want)}");
        }
        // By their order, not by their bytes.
        Assert.Equal(["decimal128:-0.05/2 decimal128:2.56/2"], Rows(table, "SELECT min(a), max(a) FROM t"));
        Assert.Equal(["decimal128:0.01/2 decimal128:2.56/2", "decimal128:-0.05/2 decimal128:0.03/2"], Rows(table, "SELECT a, b FROM t WHERE a < b"));
    }

    // a of 7 digits and b of 18 with the greatest and the least they hold, c at another scale, k in no order, n the rows; nulls in a and b.
    private static RecordBatch Money()
    {
        const int Count = 300;
        long most = 9_999_999, all = 999_999_999_999_999_999;
        long[] a = [.. Enumerable.Range(0, Count).Select(i => i switch { 7 => most, 8 => -most, _ => (i * 37 % 101 - 50) * 25 })], b = [.. Enumerable.Range(0, Count).Select(i => i % 10 == 0 ? all : i % 10 == 1 ? -all : i * 1001L - 7000)];
        long[] c = [.. Enumerable.Range(0, Count).Select(static i => (i * 13 % 60 - 20) * 5L)];
        long[] n = [.. Enumerable.Range(0, Count).Select(static i => (long)i)], k = [.. n.Select(static i => i * 7 % 5)];
        Schema schema = new([new Field("a", new Decimal128Type(7, 2), true), new Field("b", new Decimal128Type(18, 2), true), new Field("c", new Decimal128Type(9, 3), false), new Field("k", Int64Type.Default, false), new Field("n", Int64Type.Default, false)], null);
        return new(schema, [Nulled(schema.FieldsList[0].DataType, a, 9), Nulled(schema.FieldsList[1].DataType, b, 7), ArrowArrayFactory.BuildArray(Column(schema.FieldsList[2].DataType, c)), Of(k), Of(n)], Count);

        static IArrowArray Of(long[] values) => ArrowArrayFactory.BuildArray(new(Int64Type.Default, values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer((byte[])[.. MemoryMarshal.AsBytes<long>(values)])]));

        static IArrowArray Nulled(IArrowType type, long[] values, int every)
        {
            byte[] valid = new byte[(values.Length + 7) / 8];
            for (int i = 0; i < values.Length; i++) valid[i >> 3] |= (byte)(i % every != 4 ? 1 << (i & 7) : 0);
            return ArrowArrayFactory.BuildArray(new(type, values.Length, values.Length - valid.Sum(static v => int.PopCount(v)), 0, [new ArrowBuffer(valid), .. Column(type, values).Buffers[1..]]));
        }
    }

    /// <summary>Decimals a file gives in 64 bits: every result is that of a table that has them in 128, where they are computed on, and where they meet others.</summary>
    [Theory]
    [InlineData("SELECT n, a, b FROM t WHERE a > 1.5")]
    [InlineData("SELECT n FROM t WHERE a > -3.125 AND a <= 99999.99 AND b < 9999999999999999.99")] // more places than the column; its greatest
    [InlineData("SELECT n, a FROM t WHERE a < 100000000000000000000")] // beyond 64 bits
    [InlineData("SELECT n FROM t WHERE a = 2.505 OR b IN (-9999999999999999.99, 0.125, 11.08) OR a IS NULL")]
    [InlineData("SELECT n FROM t WHERE a < b AND a <> c")]
    [InlineData("SELECT n, a FROM t WHERE a < b")] // a in 128 bits beside b in 64
    [InlineData("SELECT n FROM t WHERE coalesce(a, 0) > 2.5 AND n % 2 = 0")]
    [InlineData("SELECT sum(a), sum(b), count(a), min(a), max(b), avg(a), avg(b), count(DISTINCT a), count(DISTINCT b), sum(a + b) FROM t")]
    [InlineData("SELECT k, sum(a), sum(b), sum(c), count(b), min(b), max(a), avg(b), count(DISTINCT a) FROM t GROUP BY k")]
    [InlineData("SELECT k, sum(CASE WHEN n % 3 = 0 THEN a END), sum(CASE WHEN n % 3 = 1 THEN b ELSE 0 END), sum(coalesce(a, 0)), sum(CASE WHEN a > 0 THEN a ELSE c END) FROM t GROUP BY k")]
    [InlineData("SELECT sum(CASE WHEN k = 1 THEN a ELSE 0 END), sum(CASE WHEN k = 2 THEN a ELSE 0 END), sum(CASE WHEN k = 3 THEN b ELSE 0 END), max(CASE WHEN k = 3 THEN a END) FROM t")]
    [InlineData("SELECT max(a) FROM t WHERE n < 0")]
    [InlineData("SELECT x.n, y.a, y.b FROM t x JOIN t y ON x.a = y.c WHERE y.n < 90")] // a key of two scales; columns of the side built
    [InlineData("SELECT x.k, sum(x.a), sum(y.b) FROM t x LEFT JOIN t y ON x.n = y.n + 200 GROUP BY x.k")]
    [InlineData("SELECT v, count(*) FROM (SELECT a AS v FROM t UNION ALL SELECT c FROM t UNION ALL SELECT b FROM t) u GROUP BY v")]
    [InlineData("SELECT sum(v) FROM (SELECT a AS v, n FROM t UNION ALL SELECT a, n + 1 FROM t) u WHERE n > 3")]
    [InlineData("SELECT DISTINCT k, a FROM t")]
    [InlineData("SELECT n, a, b FROM t ORDER BY a, n LIMIT 9")]
    [InlineData("SELECT n, a, sum(a) OVER (PARTITION BY k ORDER BY n) FROM t WHERE n < 40")]
    // Keys.
    [InlineData("SELECT a, count(*), sum(b) FROM t GROUP BY a")]
    [InlineData("SELECT a, k, b, min(b), max(a) FROM t GROUP BY a, k, b")]
    [InlineData("SELECT CAST(a AS DECIMAL(12, 2)) AS v, count(*) FROM t GROUP BY v")]
    [InlineData("SELECT CAST(a AS DECIMAL(30, 2)) AS v, count(*) FROM t GROUP BY v")]
    [InlineData("SELECT CASE WHEN n % 2 = 0 THEN a ELSE b END AS v, count(*) FROM t GROUP BY v")]
    [InlineData("SELECT a, k, sum(b), count(*) FROM t GROUP BY GROUPING SETS ((a), (k), (a, k), ())")]
    [InlineData("SELECT k, sum(CASE WHEN a = 1.25 THEN n END), sum(CASE WHEN a = 2.5 THEN n END), sum(CASE WHEN a = 5 THEN n END), count(CASE WHEN a = 1.255 THEN 1 END), sum(CASE WHEN a = -5 THEN b END) FROM t GROUP BY k")]
    [InlineData("SELECT DISTINCT a, b FROM t")]
    [InlineData("SELECT count(DISTINCT a), count(DISTINCT k), sum(DISTINCT a) FROM t")]
    [InlineData("SELECT x.n, y.n, y.b FROM t x JOIN t y ON x.a = y.a AND x.k = y.k WHERE x.n < 40")]
    [InlineData("SELECT x.n, y.n FROM t x JOIN t y ON x.a = y.b")] // of 7 digits and of 18
    [InlineData("SELECT x.n, y.n FROM t x JOIN t y ON x.a = y.b + 1")] // one in 64 bits, one computed in 128
    [InlineData("SELECT x.n, x.a, y.n, y.a FROM t x FULL JOIN (SELECT * FROM t WHERE n > 250) y ON x.a = y.a")]
    [InlineData("SELECT n, a FROM t WHERE a IN (SELECT a FROM t WHERE n BETWEEN 20 AND 24)")]
    [InlineData("SELECT n FROM t WHERE a NOT IN (SELECT a FROM t WHERE n BETWEEN 11 AND 12)")]
    [InlineData("SELECT n, a, b FROM t ORDER BY b DESC NULLS LAST, n LIMIT 40")]
    [InlineData("SELECT n, rank() OVER (PARTITION BY a ORDER BY b DESC), row_number() OVER (ORDER BY a, n) FROM t")]
    [InlineData("SELECT n, sum(b) OVER (PARTITION BY a ORDER BY n), min(a) OVER (PARTITION BY k), max(b) OVER (ORDER BY n ROWS 3 PRECEDING), lag(a) OVER (ORDER BY n), first_value(b) OVER (PARTITION BY k ORDER BY n) FROM t")]
    [InlineData("SELECT n, count(*) OVER (ORDER BY a RANGE BETWEEN 1.25 PRECEDING AND 2 FOLLOWING), sum(a) OVER (ORDER BY a RANGE UNBOUNDED PRECEDING) FROM t")]
    [InlineData("SELECT n, sum(a) FILTER (WHERE n % 2 = 0) OVER (PARTITION BY k), avg(a) OVER (PARTITION BY k) FROM t")]
    public void DecimalsOfAFileIn64BitsAreThoseOf128(string sql)
    {
        using RecordBatch rows = Money();
        string path = Path.Combine(_directory, "money.parquet");
        ParquetWriter.Write(path, rows.Schema, [rows], new ParquetWriteOptions { RowGroupRows = 100 });
        IBatchSource files = new ParquetBatchSource("t", ParquetDataset.Open(path));
        Assert.True(files is INarrowDecimals narrow && narrow.GivesNarrow(0) && narrow.GivesNarrow(1) && narrow.GivesNarrow(2));
        string[] want = [.. Rows(new MemoryBatchSource("t", rows.Schema, [rows]), sql).Order(StringComparer.Ordinal)], got = [.. Rows(files, sql).Order(StringComparer.Ordinal)];
        Assert.Equal(want, got);
    }

    /// <summary>Sums, counts, extremes and filters of a file's decimals never see them in 128 bits; where nobody asks for 64 the file is read in 128.</summary>
    [Theory]
    [InlineData("SELECT sum(a), count(a), min(a), max(b) FROM t WHERE n > 5", 2, 2)]
    [InlineData("SELECT k, sum(CASE WHEN n > 9 THEN a ELSE 0 END) FROM t GROUP BY k", 0, 1)]
    [InlineData("SELECT t.k, sum(t.a) FROM t JOIN t u ON t.n = u.n WHERE t.a > u.b GROUP BY t.k", 0, 2)]
    [InlineData("SELECT a, b FROM t", 0, 0)]
    [InlineData("SELECT count(*) FROM (SELECT a, max(n) FROM t GROUP BY a) x", 0, 1)]
    [InlineData("SELECT count(*) FROM t JOIN t u ON t.a = u.b", 0, 2)]
    [InlineData("SELECT max(r) FROM (SELECT rank() OVER (PARTITION BY a ORDER BY b) AS r FROM t) x", 0, 2)]
    [InlineData("SELECT sum(n) FROM (SELECT * FROM t LIMIT 250) x WHERE a > b AND a > 2", 0, 2)]
    [InlineData("SELECT sum(a), sum(a * 2) FROM t", 1, 1)]
    public void DecimalsStayIn64BitsWhereNothingElseIsAsked(string sql, int widened, int narrow)
    {
        using RecordBatch rows = Money();
        string path = Path.Combine(_directory, "stay.parquet");
        ParquetWriter.Write(path, rows.Schema, [rows]);
        Kaminari.Samidare.Sql.SqlCatalog catalog = new();
        catalog.Register("t", new ParquetBatchSource("t", ParquetDataset.Open(path)));
        var (plan, sources, _) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        Pipeline[] pipelines = [.. Kaminari.Inazuma.Binding.PlanBinder.Bind(plan, sources).Stages.SelectMany(static s => s.Pipelines)];
        Assert.Equal(widened, pipelines.Sum(static p => p.Steps.Count(static s => s is WidenStep)));
        Assert.Equal(narrow, pipelines.Where(static p => p.Source is not null).SelectMany(static p => p.Columns).Count(static c => c.Type is Decimal64Type));
    }

    /// <summary>A file in the order of a decimal: joined with itself by merging, grouped as their rows come, and read for the first rows; and the same where the memory is so small that rows go to files.</summary>
    [Theory]
    [InlineData("SELECT x.a, x.n, y.b FROM t x JOIN t y ON x.a = y.a", false)]
    [InlineData("SELECT a, count(*), sum(b) FROM t GROUP BY a", false)]
    [InlineData("SELECT n, a FROM t ORDER BY a, n LIMIT 5", false)]
    [InlineData("SELECT x.a, x.n, y.b FROM t x JOIN t y ON x.a = y.a", true)]
    [InlineData("SELECT a, b, count(*), sum(b), min(a) FROM t GROUP BY a, b", true)]
    [InlineData("SELECT n, a, b FROM t ORDER BY b, n", true)]
    [InlineData("SELECT n, a, sum(b) OVER (PARTITION BY a ORDER BY b, n) FROM t", true)]
    public void DecimalKeysInOrderAndInLittleMemory(string sql, bool spills)
    {
        using RecordBatch rows = Money();
        using RecordBatch sorted = Kaminari.Sazanami.Arrow.Compute.ArrowTake.Take(rows, [.. Enumerable.Range(0, rows.Length).OrderBy(i => ((Decimal128Array)rows.Column(0)).GetValue(i) is { } a ? a : decimal.MaxValue)], shareViewData: false);
        string path = Path.Combine(_directory, "sorted.parquet");
        ParquetWriter.Write(path, sorted.Schema, [sorted], new ParquetWriteOptions { RowGroupRows = 100, SortingColumns = [new ParquetSortingColumn("a")] });
        EngineOptions options = new(Threads: 2, BlockRows: 64, MorselRows: 64, BatchRows: 64, RowsApart: 20) { SpillFrom = 1, SpillDirectory = _directory, Spills = new() };
        string[] want = [.. Rows(new MemoryBatchSource("t", sorted.Schema, [sorted]), sql).Order(StringComparer.Ordinal)], got = [.. Rows(new ParquetBatchSource("t", ParquetDataset.Open(path), spills ? DeclaredOrder.Ignore : DeclaredOrder.Trust), sql, spills ? options : null).Order(StringComparer.Ordinal)];
        Assert.Equal(want, got);
        Assert.Equal(spills, options.Spills.Sorted + options.Spills.Grouped + options.Spills.Joined + options.Spills.Kept > 0);
    }
}
