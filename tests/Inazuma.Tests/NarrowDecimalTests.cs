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

    private static List<string> Rows(IBatchSource source, string sql)
    {
        Kaminari.Samidare.Sql.SqlCatalog catalog = new();
        catalog.Register("t", source);
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 2), inOrder).Execute();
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
}
