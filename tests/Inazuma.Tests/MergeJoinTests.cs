using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Polars.TestSupport;

namespace Inazuma.Tests;

/// <summary>Joins of two tables that say the order of their rows, merged (<see cref="EngineOptions.Merge"/>), against the same joins hashed.</summary>
[RunsLong]
public partial class MergeJoinTests
{
    internal static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    internal static LogicalPlan Scan(int slot) => LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), Tables.Schema);

    internal static LogicalPlan Join(LogicalPlan left, LogicalPlan right, string[] keys, JoinKind kind, bool nullsEqual = false, bool ordered = true, string[]? rightKeys = null, string suffix = "_r") =>
        JoinOn(left, right, [.. keys.Select(Col)], [.. (rightKeys ?? keys).Select(Col)], kind, nullsEqual, ordered, suffix);

    internal static LogicalPlan JoinOn(LogicalPlan left, LogicalPlan right, ScalarExpr[] leftKeys, ScalarExpr[] rightKeys, JoinKind kind, bool nullsEqual = false, bool ordered = true, string suffix = "_r") => LogicalPlan.NewJoin(
        left, right, ListModule.OfArray(leftKeys), ListModule.OfArray(rightKeys), kind, FSharpOption<string>.Some(suffix), JoinKeyCoalescing.KeepBoth, nullsEqual, ordered);

    /// <summary>Rows sorted by the engine itself (the order sources are checked by), in batches of a few rows, as a table that says so; or not sorted, and saying so all the same.</summary>
    private static (MemoryBatchSource Source, List<RecordBatch> Batches) Table(Random random, int rows, double nulls, (string Column, SortKey Order)[] order, DeclaredOrder declared, bool sorted = true, int batchRows = 0)
    {
        Row[] values = [.. Enumerable.Range(0, rows).Select(_ => Tables.Random(random, nulls))];
        List<RecordBatch> made = Tables.Batches(random, values);
        if (!sorted) return (new("rows", made[0].Schema, made, order, declared), made);
        try
        {
            MemoryBatchSource unsorted = new("rows", made[0].Schema, made);
            LogicalPlan sort = LogicalPlan.NewSort(Scan(0), ListModule.OfSeq(order.Select(static o => new SortOrder(Col(o.Column), o.Order.Descending, !o.Order.NullsFirst))));
            using IBatchStream stream = CompiledQuery.Create(sort, [SourceBinding.NewTable(unsorted)], new(Threads: 1, BatchRows: batchRows > 0 ? batchRows : random.Next(1, 200))).Execute();
            List<RecordBatch> batches = [];
            while (stream.ReadNextRecordBatch() is { } batch) batches.Add(batch);
            if (batches.Count == 0)
            {
                using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> none = new();
                batches.Add(none.ExportBatch());
            }
            return (new("rows", batches[0].Schema, batches, order, declared), batches);
        }
        finally
        {
            foreach (RecordBatch batch in made) batch.Dispose();
        }
    }

    internal static List<string> Rows(LogicalPlan plan, IBatchSource[] sources, EngineOptions options, int merged, int[]? leansOn = null)
    {
        CompiledQuery query = CompiledQuery.Create(plan, [.. sources.Select(SourceBinding.NewTable)], options);
        Assert.Equal(merged, query.Merged);
        if (leansOn is not null) Assert.Equal(leansOn, query.LeansOn);
        using IBatchStream stream = query.Execute();
        return [.. Tables.Rows(stream, IrOps.InferSchema(plan)).Select(static row => string.Join("|", row.Select(static v => v switch
        {
            null => "~",
            double d => BitConverter.DoubleToInt64Bits(d).ToString(),
            float f => BitConverter.SingleToInt32Bits(f).ToString(),
            DateTime t => t.Ticks.ToString(),
            _ => v.ToString(),
        })))];
    }

    private static readonly string[][] s_keys = [["I"], ["L"], ["S"], ["U"], ["D"], ["F"], ["T"], ["V"], ["B"], ["Day"], ["At"], ["M"], ["I", "T"], ["B", "L"], ["Day", "D"], ["S", "I", "U"]];

    /// <summary>
    /// Random tables in random orders of random keys, in batches of a few rows, joined every way a merge can be: the merged join gives
    /// the hashed one's rows, in its order where the plan keeps one, whatever the threads, blocks and morsels; and it is merged.
    /// </summary>
    [Fact]
    public void MergedJoins_GiveWhatHashedOnesGive()
    {
        var (from, to) = Environment.GetEnvironmentVariable("INAZUMA_MERGE_ROUNDS")?.Split('-') is [var a, var b] ? (int.Parse(a), int.Parse(b)) : (0, 300);
        long pairs = 0;
        MergingWatch watch = new();
        for (int round = from; round < to; round++)
        {
            Random random = new(53000000 + round);
            string[] keys = s_keys[random.Next(s_keys.Length)];
            (string, SortKey)[] order = [.. keys.Select(k => (k, new SortKey(random.Next(3) == 0, random.Next(2) == 0)))];
            int[] sizes = [0, 1, 2, 63, 64, 65, 200, 300];
            double nulls = random.Next(3) * 0.2;
            var (left, leftBatches) = Table(random, sizes[random.Next(sizes.Length)], nulls, order, DeclaredOrder.Check);
            var (right, rightBatches) = Table(random, sizes[random.Next(sizes.Length)], random.Next(3) * 0.2, order, DeclaredOrder.Check);
            try
            {
                JoinKind kind = random.Next(4) switch { 0 => JoinKind.Inner, 1 => JoinKind.Left, 2 => JoinKind.Semi, _ => JoinKind.Anti };
                bool ordered = random.Next(3) > 0, nullsEqual = random.Next(2) == 0;
                LogicalPlan l = Scan(0), r = Scan(1);
                if (random.Next(3) == 0) l = LogicalPlan.NewFilter(l, ScalarExpr.NewBinary(BinaryOp.NotEq, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(1))));
                if (random.Next(3) == 0) r = LogicalPlan.NewFilter(r, ScalarExpr.NewBinary(BinaryOp.Lt, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(3))));
                // A filter that keeps every row (its morsels are handed on as they lie), alone or with the one above. (Drawn apart, so that
                // the rounds stay those they were.)
                Random kept = new(59000000 + round);
                ScalarExpr every = ScalarExpr.NewBinary(BinaryOp.Or, ScalarExpr.NewUnary(UnaryOp.IsNull, Col("S")), ScalarExpr.NewBinary(BinaryOp.Lt, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(100))));
                if (kept.Next(3) == 0) l = LogicalPlan.NewFilter(l, every);
                if (kept.Next(3) == 0) r = LogicalPlan.NewFilter(r, every);
                // The right side's columns under names of their own, or a few of them.
                if (random.Next(3) == 0) r = LogicalPlan.NewProject(r, ListModule.OfSeq(keys.Append("V").Distinct().Select(static c => Tuple.Create(c, Col(c)))));
                LogicalPlan plan = Join(l, r, keys, kind, nullsEqual, ordered);
                switch (random.Next(5))
                {
                    case 0:
                        plan = LogicalPlan.NewProject(plan, ListModule.OfArray([Tuple.Create("n", ScalarExpr.NewAggregation(AggKind.Len, FSharpOption<ScalarExpr>.None, false))]));
                        break;
                    case 1 when ordered:
                        plan = LogicalPlan.NewLimit(plan, random.Next(3), (uint)random.Next(1, 500));
                        break;
                    case 2:
                        plan = LogicalPlan.NewProject(plan, ListModule.OfSeq(((string[])["T", "L"]).Select(static c => Tuple.Create(c, Col(c)))));
                        break;
                }
                int block = 64 << random.Next(3);
                EngineOptions options = new(BlockRows: block, Threads: random.Next(4) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows: block << random.Next(3), BatchRows: random.Next(2) == 0 ? 7 : 65536, PassRows: random.Next(2) == 0 ? 1 : 8192,
                    // Items ahead also for one thread; hardly a byte to hold ahead (a left batch whose right rows are in more than one batch is then the reading thread's), some, or more than there is.
                    MergeAhead: random.Next(4) switch { 0 => 1, 1 => 3, _ => 0 }, AheadBytes: random.Next(3) switch { 0 => 1, 1 => 2000, _ => 64 << 20 },
                    // The rows of one key as left rows by right rows from few pairs on, from more, or never.
                    RunPairs: random.Next(3) switch { 0 => 0, 1 => 20, _ => 300 }) { Merging = watch };
                List<string> hashed = Rows(plan, [left, right], options with { Merge = false, Group = false }, 0, []), merged = Rows(plan, [left, right], options with { Merge = true }, 1);
                if (!ordered)
                {
                    hashed.Sort(StringComparer.Ordinal);
                    merged.Sort(StringComparer.Ordinal);
                }
                Assert.True(hashed.SequenceEqual(merged), $"round {round}: {kind} on {string.Join(", ", keys)}, {hashed.Count} rows hashed, {merged.Count} merged; first difference at row {hashed.Zip(merged).TakeWhile(static p => p.First == p.Second).Count()}");
                pairs += merged.Count;
            }
            catch (Exception e) when (e is not Xunit.Sdk.XunitException)
            {
                throw new InvalidOperationException($"round {round}: {e.Message}", e);
            }
            finally
            {
                foreach (RecordBatch batch in leftBatches) batch.Dispose();
                foreach (RecordBatch batch in rightBatches) batch.Dispose();
            }
        }
        if (to - from < 300) return;
        Assert.True(pairs > 30_000, $"only {pairs} rows were compared");
        // No way of pairing that the rounds do not take: items, left batches the reading thread pairs alone, items gone on with.
        Assert.True(watch.Items >= (to - from) / 2 && watch.Alone >= (to - from) / 20 && watch.Continued >= (to - from) / 20 && watch.Runs >= (to - from) / 20,
            $"{watch.Items} items, {watch.Alone} times alone, {watch.Continued} gone on with, {watch.Runs} runs of one key not written");
    }

    private static readonly string[] s_integers = ["S", "I", "U", "L"];

    /// <summary>
    /// Three random tables, each in the order of an integer column of its own type, joined one after another by those columns: the
    /// first join merged, whether it is to keep the order or not, and the second one by the first table's key or by the second
    /// table's, which equals it in the rows of an inner join. As many joins merge as the rule says, and the rows are the hashed joins'.
    /// </summary>
    [Fact]
    public void MergedChainsOfJoins_GiveWhatHashedOnesGive()
    {
        var (from, to) = Environment.GetEnvironmentVariable("INAZUMA_MERGE_ROUNDS")?.Split('-') is [var a, var b] ? (int.Parse(a), int.Parse(b)) : (0, 150);
        MergingWatch watch = new();
        long rows = 0, byRight = 0;
        int chains = 0;
        for (int round = from; round < to; round++)
        {
            Random random = new(54000000 + round);
            string[] keys = [.. Enumerable.Range(0, 3).Select(_ => s_integers[random.Next(s_integers.Length)])];
            SortKey how = new(random.Next(3) == 0, random.Next(2) == 0);
            int[] sizes = [0, 1, 30, 64, 90, 64, 90, 120];
            List<RecordBatch> all = [];
            MemoryBatchSource[] sources = [.. keys.Select(key =>
            {
                var (source, batches) = Table(random, sizes[random.Next(sizes.Length)], random.Next(3) * 0.2, [(key, how)], DeclaredOrder.Check);
                all.AddRange(batches);
                return source;
            })];
            try
            {
                JoinKind Kind() => random.Next(4) switch { 0 => JoinKind.Left, 1 => JoinKind.Semi, 2 => JoinKind.Anti, _ => JoinKind.Inner };
                JoinKind lower = Kind(), upper = Kind();
                bool lowerOrdered = random.Next(2) == 0, upperOrdered = random.Next(2) == 0, lowerNullsEqual = random.Next(4) == 0;
                // The second table's key, where the first join gives it; as a cast written in the plan, at times.
                bool right = (lower.IsInner || lower.IsLeft) && random.Next(2) == 0, written = random.Next(3) == 0;
                LogicalPlan first = JoinOn(Scan(0), Scan(1), [Col(keys[0])], [Col(keys[1])], lower, lowerNullsEqual, lowerOrdered);
                if (random.Next(3) == 0) first = LogicalPlan.NewFilter(first, ScalarExpr.NewBinary(BinaryOp.NotEq, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(1))));
                ScalarExpr leftKey = Col(right ? keys[1] + "_r" : keys[0]), rightKey = Col(keys[2]);
                if (written) (leftKey, rightKey) = (ScalarExpr.NewCast(leftKey, LogicalTypes.Int64, false), ScalarExpr.NewCast(rightKey, LogicalTypes.Int64, false));
                LogicalPlan plan = JoinOn(first, Scan(2), [leftKey], [rightKey], upper, random.Next(4) == 0, upperOrdered, "_c");
                plan = random.Next(3) == 0
                    ? LogicalPlan.NewProject(plan, ListModule.OfArray([Tuple.Create("n", ScalarExpr.NewAggregation(AggKind.Len, FSharpOption<ScalarExpr>.None, false))]))
                    // A column of each table the joins give.
                    : LogicalPlan.NewProject(plan, ListModule.OfSeq(((string[])["T", "L", "S", .. lower.IsInner || lower.IsLeft ? (string[])["V_r"] : [], .. upper.IsInner || upper.IsLeft ? (string[])["V_c"] : []]).Select(static c => Tuple.Create(c, Col(c)))));
                // The first join's rows come by the first table's key, and by the second one's where every row has it equal to that one.
                int expected = !right || lower.IsInner && !lowerNullsEqual ? 2 : 1;
                int block = 64 << random.Next(3);
                EngineOptions options = new(BlockRows: block, Threads: random.Next(4) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows: block << random.Next(3), BatchRows: random.Next(2) == 0 ? 7 : 65536, PassRows: random.Next(2) == 0 ? 1 : 8192,
                    // Items ahead also for one thread; hardly a byte to hold ahead (a left batch whose right rows are in more than one batch is then the reading thread's), some, or more than there is.
                    MergeAhead: random.Next(4) switch { 0 => 1, 1 => 3, _ => 0 }, AheadBytes: random.Next(3) switch { 0 => 1, 1 => 2000, _ => 64 << 20 },
                    // The rows of one key as left rows by right rows from few pairs on, from more, or never.
                    RunPairs: random.Next(3) switch { 0 => 0, 1 => 20, _ => 300 }) { Merging = watch };
                List<string> hashed = Rows(plan, sources, options with { Merge = false, Group = false }, 0, []), merged = Rows(plan, sources, options with { Merge = true }, expected, expected == 2 ? [0, 1, 2] : [0, 1]);
                if (!(lowerOrdered && upperOrdered))
                {
                    hashed.Sort(StringComparer.Ordinal);
                    merged.Sort(StringComparer.Ordinal);
                }
                Assert.True(hashed.SequenceEqual(merged), $"round {round}: {lower} on {keys[0]} = {keys[1]}, then {upper} by {(right ? "the right key" : "the left key")} = {keys[2]}, {hashed.Count} rows hashed, {merged.Count} merged; first difference at row {hashed.Zip(merged).TakeWhile(static p => p.First == p.Second).Count()}");
                rows += merged.Count;
                chains += expected - 1;
                byRight += right && expected == 2 ? merged.Count : 0;
            }
            catch (Exception e) when (e is not Xunit.Sdk.XunitException)
            {
                throw new InvalidOperationException($"round {round}: {e.Message}", e);
            }
            finally
            {
                foreach (RecordBatch batch in all) batch.Dispose();
            }
        }
        if (to - from >= 150) Assert.True(rows > 10_000 && chains > 80 && byRight > 1000, $"only {rows} rows were compared, {chains} chains merged, {byRight} rows of chains by the right key");
    }
}
