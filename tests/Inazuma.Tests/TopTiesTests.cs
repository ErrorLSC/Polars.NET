using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;

namespace Inazuma.Tests;

/// <summary>The first rows of a sort whose keys have few values: which of the rows that tie are among them is told by their places, whatever a thread leaves out early.</summary>
public sealed class TopTiesTests
{
    [Fact]
    public void TheFirstRows_AreThoseOfTheWholeSort()
    {
        Random random = new(21);
        // Values that get better on the way, and long runs of equal ones; the last rows more than a thread keeps before it cuts.
        Row[] rows = [.. Enumerable.Range(0, 24_000).Select(i => Tables.Random(random, 0.1) with { S = (short)(random.Next(3) + (i < 9000 ? 2 : 0)), L = i, I = random.Next(3) })];
        List<RecordBatch> batches = Tables.Batches(random, rows);
        try
        {
            MemoryBatchSource table = new("rows", batches[0].Schema, batches);
            LogicalPlan scan = LogicalPlan.NewProject(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), Tables.Schema),
                ListModule.OfSeq(Tables.Schema.Fields.Select(static f => Tuple.Create(f.Name, ScalarExpr.NewColumn(f.Name)))));
            foreach (string[] keys in (string[][])[["S"], ["I"], ["B"], ["T"], ["F"], ["D"], ["U"], ["Day"], ["M"], ["S", "T"], ["B", "D"]])
            {
                foreach (var (descending, nullsLast) in ((bool, bool)[])[(false, false), (true, false), (true, true), (false, true)])
                {
                    LogicalPlan sorted = LogicalPlan.NewSort(scan, ListModule.OfSeq(keys.Select(k => new SortOrder(ScalarExpr.NewColumn(k), descending, nullsLast))));
                    List<object?> all = Places(sorted, new(Threads: 4));
                    foreach (int threads in (int[])[1, 4])
                    {
                        EngineOptions options = new(BlockRows: 256, MorselRows: 2048, Threads: threads);
                        foreach (int count in (int[])[1, 10, 1500])
                        {
                            Assert.Equal(all.Take(count), Places(LogicalPlan.NewLimit(sorted, 0, (uint)count), options));
                            Assert.Equal(all.TakeLast(count), Places(LogicalPlan.NewLimit(sorted, -count, (uint)count), options));
                        }
                    }
                }
            }

            // Where the rows a plan gives stood: of all their columns, which it sorts or fetches, the one that is read here.
            List<object?> Places(LogicalPlan plan, EngineOptions options)
            {
                List<object?> places = [];
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(table)], options).Execute();
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        IArrowArray place = batch.Column(1);
                        for (int i = 0; i < batch.Length; i++) places.Add(Tables.Value(place, i));
                    }
                }
                return places;
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }
}
