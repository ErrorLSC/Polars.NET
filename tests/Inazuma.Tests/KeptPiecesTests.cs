using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Data.Building;
using Microsoft.FSharp.Core;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

/// <summary>Rows kept for several readers (a subplan read twice, rows to be numbered) lie in pieces: those of many rows as they were made, those of few put together.</summary>
[Collection(nameof(MemoryTests))]
public sealed class KeptPiecesTests
{
    private static Row Of(int i) => new(i, 3L * i, (short)(i % 100), null, null, null, i % 7 == 0 ? null : $"a text of row {i}, long", $"v{i}", null, null, null, null);

    [Theory]
    [InlineData(new[] { 5 }, new[] { 5 })]
    [InlineData(new[] { 0 }, new[] { 0 })]
    [InlineData(new[] { 10, 12, 10 }, new[] { 10, 12, 10 })] // many rows each: as they are
    [InlineData(new[] { 3, 4, 9, 9, 9, 2 }, new[] { 16, 20 })] // few each: as many together as go into one of 20
    [InlineData(new[] { 3, 4, 30, 1, 2, 10, 9 }, new[] { 7, 30, 3, 10, 9 })] // those of few rows beside one another alone
    [InlineData(new[] { 3, 4, 30, 1, 2, 10, 9 }, new[] { 9, 10, 3, 30, 7 }, true)] // from the last row to the first
    [InlineData(new[] { 5 }, new[] { 5 }, true)]
    [InlineData(new[] { 0 }, new[] { 0 }, true)]
    public void PiecesOfFewRowsAreOne_TheOthersAreAsTheyWere(int[] lengths, int[] pieces, bool turned = false)
    {
        long before = NativeMemoryLedger.Bytes;
        int count = lengths.Sum();
        using (ArrowRowBuilder<Row> builder = new())
        {
            builder.AppendRange([.. Enumerable.Range(0, count).Select(Of)]);
            using RecordBatch all = builder.ExportBatch();
            List<RecordBatch> batches = [];
            foreach (int length in lengths) batches.Add(ArrowBatches.SliceShared(all.Schema, [.. all.Arrays], batches.Sum(static b => b.Length), length));
            int place = all.Schema.GetFieldIndex("I"), number = all.Schema.GetFieldIndex("L");
            using IRowBlocks rows = KeptPieces.Of(batches, [number, place], threads: 4, turned, leastRows: 10, mostRows: 20);
            Assert.Equal(count, rows.Rows);
            using BlockScratch scratch = new();
            List<int> found = [];
            for (int start = 0; start < count;)
            {
                int end = Math.Min(count, rows.EndOfPiece(start));
                found.Add(end - start);
                // Every row on its own, too: whatever the row, the piece it lies in ends there.
                for (int row = start; row < end; row++)
                {
                    Assert.Equal(end, Math.Min(count, rows.EndOfPiece(row)));
                    int given = turned ? count - 1 - row : row;
                    Assert.Equal(given, rows.Block(1, row, 1, scratch).As<int>()[0]);
                    Assert.Equal(3L * given, rows.Block(0, row, end - row, scratch).As<long>()[0]);
                    Assert.Equal(3L * (turned ? count - end : end - 1), rows.Block(0, row, end - row, scratch).As<long>()[end - row - 1]);
                }
                start = end;
            }
            Assert.Equal(pieces.Where(static p => p > 0), found);
        }
        Assert.Equal(before, NativeMemoryLedger.Bytes);
    }

    /// <summary>A subplan two parts of a plan read, numbered in one of them: the same rows, in their order, for one thread and for several, whether a thread keeps many rows of a morsel or few.</summary>
    [Theory]
    [InlineData(1, 1)]
    [InlineData(4, 1)]
    [InlineData(4, 50)]
    public void ASubplanReadTwice_HasItsRowsInOrder(int threads, int one)
    {
        const int Rows = 40000;
        long before = NativeMemoryLedger.Bytes;
        using (ArrowRowBuilder<Row> builder = new())
        {
            builder.AppendRange([.. Enumerable.Range(0, Rows).Select(Of)]);
            using RecordBatch all = builder.ExportBatch();
            LogicalPlan kept = LogicalPlan.NewShared(1, Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("S"), Lit(LiteralValue.NewInt16((short)(100 / one))))), ("I", Col("I")), ("T", Col("T"))));
            LogicalPlan plan = LogicalPlan.NewUnion(Project(LogicalPlan.NewWithRowIndex(kept, "n", FSharpOption<uint>.None), ("n", Col("n")), ("I", Col("I")), ("T", Col("T"))),
                Project(LogicalPlan.NewWithRowIndex(kept, "n", FSharpOption<uint>.None), ("n", Col("n")), ("I", Col("I")), ("T", Col("T"))), true);
            List<object?[]> rows = Tables.Run(plan, new MemoryBatchSource("rows", all.Schema, [all]), new(BlockRows: 512, Threads: threads, MorselRows: 10240));
            (object?, object?, object?)[] once = [.. Enumerable.Range(0, Rows).Where(i => i % 100 < 100 / one).Select(static (i, n) => ((object?)(uint)n, (object?)i, (object?)Of(i).T))];
            Assert.Equal([.. once, .. once], rows.Select(static r => (r[0], r[1], r[2])));
        }
        Assert.Equal(before, NativeMemoryLedger.Bytes);
    }
}
