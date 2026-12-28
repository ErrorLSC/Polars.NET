using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;

namespace Inazuma.Tests;

/// <summary>
/// Decimals of 32 and 64 bits, which are fixed-size binaries to Arrow: carried, sorted, grouped and joined by as the numbers they are, and where the
/// engine does not compute with them refused, never compared by their bytes.
/// </summary>
public sealed class NarrowDecimalTests
{
    private static readonly long[] A = [256, 1, -5, 1], B = [1, 256, 3, 1];

    private static IArrowArray Column(IArrowType type, long[] values)
    {
        byte[] bytes = type is Decimal32Type ? [.. MemoryMarshal.AsBytes<int>([.. values.Select(static v => (int)v)])] : [.. MemoryMarshal.AsBytes<long>(values)];
        return ArrowArrayFactory.BuildArray(new ArrayData(type, values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
    }

    private static long Value(IArrowArray array, int i) => array switch
    {
        Decimal32Array a => MemoryMarshal.Read<int>(a.ValueBuffer.Span[((a.Offset + i) * 4)..]),
        Decimal64Array a => MemoryMarshal.Read<long>(a.ValueBuffer.Span[((a.Offset + i) * 8)..]),
        _ => throw new NotSupportedException(array.Data.DataType.Name),
    };

    private static List<(long, long)> Run(IArrowType type, Func<LogicalPlan, LogicalPlan> plan)
    {
        Schema schema = new([new Field("a", type, true), new Field("b", type, true)], null);
        using RecordBatch batch = new(schema, [Column(type, A), Column(type, B)], A.Length);
        MemoryBatchSource source = new("t", schema, [batch]);
        CompiledQuery query = CompiledQuery.Create(plan(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema)), [SourceBinding.NewTable(source)], null);
        using IBatchStream stream = query.Execute();
        List<(long, long)> rows = [];
        while (stream.ReadNextRecordBatch() is { } got)
        {
            using (got)
            {
                for (int i = 0; i < got.Length; i++) rows.Add((Value(got.Column(0), i), Value(got.Column(got.ColumnCount - 1), i)));
            }
        }
        return rows;
    }

    public static TheoryData<int> Widths => [32, 64];

    [Theory]
    [MemberData(nameof(Widths))]
    public void AreTakenForNumbersOrRefused(int bits)
    {
        IArrowType type = bits == 32 ? new Decimal32Type(9, 2) : new Decimal64Type(18, 2);
        ScalarExpr a = ScalarExpr.NewColumn("a"), b = ScalarExpr.NewColumn("b");
        Assert.Equal(A.Zip(B), Run(type, static scan => scan));
        Assert.Equal([-5, 1, 1, 256], Run(type, scan => LogicalPlan.NewSort(scan, ListModule.OfSeq([new SortOrder(a, false, true)]))).Select(static r => r.Item1));
        Assert.Equal([-5, 1, 256], Run(type, scan => LogicalPlan.NewDistinct(LogicalPlan.NewProject(scan, ListModule.OfSeq([Tuple.Create("a", a)])), null, DistinctKeep.Any, false)).Select(static r => r.Item1).Order());
        // Equal by their bytes; in order they are not.
        Assert.Equal([(1, 1)], Run(type, scan => LogicalPlan.NewFilter(scan, ScalarExpr.NewBinary(BinaryOp.Eq, a, b))));
        foreach (BinaryOp op in (BinaryOp[])[BinaryOp.Lt, BinaryOp.LtEq, BinaryOp.Gt, BinaryOp.GtEq])
            Assert.Throws<UnsupportedPlanException>(() => Run(type, scan => LogicalPlan.NewFilter(scan, ScalarExpr.NewBinary(op, a, b))));
        foreach (AggKind kind in (AggKind[])[AggKind.Min, AggKind.Max])
            Assert.Throws<UnsupportedPlanException>(() => Run(type, scan => LogicalPlan.NewGroupBy(scan, ListModule.Empty<ScalarExpr>(),
                ListModule.OfSeq([Tuple.Create("m", ScalarExpr.NewAggregation(kind, a, false))]), null, false)));
    }
}
