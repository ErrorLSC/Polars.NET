using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Seseragi.Files.Tests;

using static Inazuma.Tests.WindowTests;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

// Plans that are no single chain: unions, subplans read more than once; and rows numbered, or kept once.
public sealed class GraphTests
{
    [ThreadStatic] internal static int s_shared;

    internal static LogicalPlan Distinct(LogicalPlan plan, string[]? subset, DistinctKeep keep, bool inOrder) =>
        LogicalPlan.NewDistinct(plan, subset is null ? null : FSharpOption<FSharpList<string>>.Some(ListModule.OfArray(subset)), keep, inOrder);

    /// <summary>The rows with some left out, then again with others left out: of one subplan computed once, or written twice.</summary>
    internal static (LogicalPlan, Model) United(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, int depth)
    {
        // Written twice, a subplan whose rows have no order may come in two: for a multiset of rows that is the same.
        LogicalPlan source = random.Next(3) > 0 ? LogicalPlan.NewShared(Interlocked.Increment(ref s_shared), plan) : plan;
        var (left, right) = (Side(), Side());
        bool all = random.Next(3) > 0;
        // Columns are matched by their names, wherever they stand.
        string[] names = [.. model.Columns.Select(static c => c.Name)];
        LogicalPlan shuffled = random.Next(2) == 0 ? right.Plan : Project(right.Plan, [.. names.Shuffle().Select(static n => (n, Col(n)))]);
        List<object?[]> rows = [.. left.Rows, .. right.Rows];
        return (LogicalPlan.NewUnion(left.Plan, shuffled, all), model with { Rows = all ? rows : [.. rows.Distinct(new Keys())] });

        (LogicalPlan Plan, List<object?[]> Rows) Side()
        {
            switch (random.Next(model.InOrder ? 4 : 3))
            {
                case 0:
                    return (source, model.Rows);
                case 1 or 2:
                    ScalarExpr predicate = expressions.Of(LogicalTypes.Boolean, model.Columns, depth);
                    return (LogicalPlan.NewFilter(source, predicate), [.. model.Rows.Where(r => IrEvaluator.Eval(predicate, model.At(r)) is true)]);
                default:
                    int offset = random.Next(100), count = random.Next(4) * 50;
                    return (LogicalPlan.NewLimit(source, offset, (uint)count), [.. model.Rows.Skip(offset).Take(count)]);
            }
        }
    }

    internal static (LogicalPlan, Model) Distinct(Random random, LogicalPlan plan, Model model)
    {
        bool inOrder = model.InOrder && random.Next(2) == 0;
        // Which row of those equal in some columns is kept depends on the rows' order.
        if (!model.InOrder || random.Next(3) == 0)
            return (Distinct(plan, null, random.Next(2) == 0 ? DistinctKeep.Any : DistinctKeep.First, inOrder), model with { Rows = [.. model.Rows.Distinct(new Keys())], InOrder = inOrder });
        int[] subset = [.. Enumerable.Range(0, model.Columns.Count).Shuffle().Take(random.Next(1, 4))];
        // The first of each as a sort puts them (SQL's DISTINCT ON), by some of those columns too: rows that cannot be the first are left out before it.
        if (random.Next(2) == 0)
        {
            int[] by = [.. subset.Where(_ => random.Next(2) == 0), .. Enumerable.Range(0, model.Columns.Count).Shuffle().Take(random.Next(3))];
            if (by.Length > 0) (plan, model) = SortedBy(plan, model, [.. by.Shuffle().Select(c => (Col(model.Columns[c].Name), random.Next(2) == 0, random.Next(2) == 0))]);
        }
        return (Distinct(plan, [.. subset.Select(c => model.Columns[c].Name)], DistinctKeep.First, inOrder),
            model with { Rows = [.. model.Rows.DistinctBy(r => (object?[])[.. subset.Select(c => r[c])], new Keys())], InOrder = inOrder });
    }

    /// <summary>Of a sort that only the first row of each group is read of, the rows that cannot be one are left out on the way: not where every row is read, or the last.</summary>
    [Fact]
    public void TheFirstRowsOfASort_AreNotSortedWithAll()
    {
        Row[] rows = [.. Enumerable.Range(0, 5000).Select(static i => new Row(i % 7, i * 37 % 1000 / 3, null, null, null, null, i % 11 == 0 ? null : $"t{i * 31 % 13}", $"{i}", null, null, null, null))];
        LogicalPlan sorted = Sort(Scan(), (Col("I"), false, false), (Col("L"), true, true), (Col("T"), false, false));
        Assert.True(Leaves(Distinct(sorted, ["I"], DistinctKeep.First, true)) && Leaves(Distinct(sorted, ["I", "L", "T"], DistinctKeep.First, true)));
        // (By the first key that tells rows of one group apart, not by the group's own.)
        Assert.All(Steps(Distinct(sorted, ["I"], DistinctKeep.First, true)).OfType<LeadingStep>(), static s => Assert.Equal(2, s.Reads.Distinct().Count()));
        Assert.False(Leaves(sorted) || Leaves(Distinct(sorted, null, DistinctKeep.First, true)) || Leaves(Distinct(Scan(), ["I"], DistinctKeep.First, true)));
        foreach (string[] of in (string[][])[["I"], ["T"], ["L"], ["I", "L", "T"], ["V"]])
        foreach (int threads in (int[])[1, 6])
        {
            int[] at = [.. of.Select(static c => "ILSUFDTV".IndexOf(c[0]))];
            var (_, model) = SortedBy(Scan(), Start(rows), [(Col("I"), false, false), (Col("L"), true, true), (Col("T"), false, false)]);
            List<object?[]> first = [.. model.Rows.DistinctBy(r => (object?[])[.. at.Select(c => r[c])], new Keys())];
            Assert.Equal(first, WithRows(new Random(threads), rows, source => Tables.Run(Distinct(sorted, of, DistinctKeep.First, true), source, new(BlockRows: 128, Threads: threads, MorselRows: 256))));
        }

        static IEnumerable<Step> Steps(LogicalPlan plan) => PlanBinder.Bind(plan, [SourceBinding.NewTable(NoRows)]).Stages.SelectMany(static s => s.Pipelines).SelectMany(static p => p.Steps);

        static bool Leaves(LogicalPlan plan) => Steps(plan).Any(static s => s is LeadingStep);
    }

    internal static (LogicalPlan, Model) Numbered(Random random, LogicalPlan plan, Model model)
    {
        string name = $"n{model.Columns.Count}";
        while (model.Columns.Any(c => c.Name == name)) name += "'";
        uint? first = random.Next(3) switch { 0 => null, 1 => 7u, _ => 4_000_000_000u };
        return (LogicalPlan.NewWithRowIndex(plan, name, first is { } f ? FSharpOption<uint>.Some(f) : null),
            new([(name, LogicalTypes.UInt32), .. model.Columns], [.. model.Rows.Select((r, i) => (object?[])[(first ?? 0) + (uint)i, .. r])]));
    }

    [ThreadStatic]
    internal static Model? s_start; // the table of the plan being grown

    /// <summary>The rows joined with others: of the table again, or of the plan itself.</summary>
    /// <param name="by">The columns both sides are joined by, where the keys are not to be drawn: with the table itself then, as it is or filtered, by a join that can be merged.</param>
    internal static (LogicalPlan, Model) Joined(Random random, LogicalPlan plan, Model model, RandomExpressions expressions, string[]? by = null)
    {
        LogicalPlan left = plan, right;
        Model other;
        if (by is null && random.Next(4) == 0)
        {
            left = right = LogicalPlan.NewShared(Interlocked.Increment(ref s_shared), plan);
            other = model;
        }
        else (right, other) = (Scan(), s_start!);
        if (random.Next(2) == 0)
        {
            ScalarExpr predicate = expressions.Of(LogicalTypes.Boolean, other.Columns, 2);
            (right, other) = (LogicalPlan.NewFilter(right, predicate), other with { Rows = [.. other.Rows.Where(r => IrEvaluator.Eval(predicate, other.At(r)) is true)] });
        }
        if (by is null && random.Next(3) == 0) (right, other) = Distinct(random, right, other);

        // Keys of one type each, columns or computed.
        List<(ScalarExpr Left, ScalarExpr Right)> keys = [.. (by ?? []).Select(static name => (Col(name), Col(name)))];
        for (int k = by is null ? random.Next(1, 4) : 0; k > 0; k--)
        {
            var (name, type) = model.Columns[random.Next(model.Columns.Count)];
            var same = other.Columns.Where(c => c.Type.Equals(type)).ToArray();
            if (same.Length == 0) continue;
            keys.Add((random.Next(5) == 0 ? ScalarExpr.NewCoalesce(ListModule.OfArray([Col(name), Col(name)])) : Col(name), Col(same[random.Next(same.Length)].Name)));
        }
        if (keys.Count == 0) return (plan, model);
        bool ordered = random.Next(2) == 0;
        bool nullsEqual = random.Next(2) == 0;
        JoinKind kind = random.Next(by is null ? 6 : 4) switch { 0 => JoinKind.Inner, 1 => JoinKind.Left, 2 => JoinKind.Semi, 3 => JoinKind.Anti, 4 => JoinKind.Full, _ => JoinKind.Cross };
        if (kind.IsCross)
        {
            // A few rows of the right side, when that one can be cut.
            if (other.Rows.Count > 8 && other.InOrder) (right, other) = (LogicalPlan.NewLimit(right, 0, 8), other with { Rows = [.. other.Rows.Take(8)] });
            keys.Clear();
        }
        JoinKeyCoalescing coalesce = random.Next(3) switch { 0 => JoinKeyCoalescing.Default, 1 => JoinKeyCoalescing.Coalesce, _ => JoinKeyCoalescing.KeepBoth };
        object?[] Key(Model of, object?[] row, IEnumerable<ScalarExpr> key) => [.. key.Select(k => IrEvaluator.Eval(k, of.At(row)))];
        ILookup<object?[], object?[]> byKey = other.Rows.ToLookup(r => Key(other, r, keys.Select(static k => k.Right)), new Keys());
        List<object?[]>[] matches = [.. model.Rows.Select(r => Key(model, r, keys.Select(static k => k.Left)) is var key && !nullsEqual && key.Contains(null) ? [] : byKey[key].ToList())];
        if (!kind.IsSemi && !kind.IsAnti)
        {
            // Not every product: a few thousand rows, and columns that do not double each time.
            bool large = matches.Sum(static m => (long)m.Count) > 20_000 || model.Columns.Count > 30;
            if (large && kind.IsCross) return (plan, model);
            if (large) kind = JoinKind.Semi;
        }
        FSharpList<ScalarExpr> leftOn = ListModule.OfSeq(keys.Select(static k => k.Left)), rightOn = ListModule.OfSeq(keys.Select(static k => k.Right));
        string suffix = $"_{model.Columns.Count}";
        LogicalPlan joined = LogicalPlan.NewJoin(left, right, leftOn, rightOn, kind, FSharpOption<string>.Some(suffix), coalesce, nullsEqual, ordered);
        if (kind.IsSemi || kind.IsAnti) return (joined, model with { Rows = [.. model.Rows.Where((_, i) => matches[i].Count > 0 == kind.IsSemi)], InOrder = ordered && model.InOrder });
        string[] merged = IrOps.CoalescedRightKeys(kind, coalesce, leftOn, rightOn);
        int[] kept = [.. Enumerable.Range(0, other.Columns.Count).Where(c => !merged.Contains(other.Columns[c].Name))];
        HashSet<string> names = [.. model.Columns.Select(static c => c.Name)];
        List<(string Name, LogicalType Type)> columns = [.. model.Columns, .. kept.Select(c => (names.Contains(other.Columns[c].Name) ? other.Columns[c].Name + suffix : other.Columns[c].Name, other.Columns[c].Type))];
        if (columns.DistinctBy(static c => c.Name).Count() < columns.Count) return (plan, model);
        List<object?[]> rows = [.. model.Rows.SelectMany((r, i) => matches[i].Select(m => (object?[])[.. r, .. kept.Select(c => m[c])])
            .DefaultIfEmpty(kind.IsLeft || kind.IsFull ? [.. r, .. kept.Select(static _ => (object?)null)] : []).Where(static x => x.Length > 0))];
        if (kind.IsFull)
        {
            HashSet<object?[]> met = new(matches.SelectMany(static m => m), ReferenceEqualityComparer.Instance);
            foreach (object?[] row in other.Rows.Where(r => !met.Contains(r)))
            {
                object?[] left0 = new object?[model.Columns.Count];
                // The left key's column has the right one's value where the two are one.
                if (merged.Length > 0)
                {
                    foreach (var (l, r) in keys.Select(static k => (((ScalarExpr.Column)k.Left).name, ((ScalarExpr.Column)k.Right).name)).Reverse()) left0[model.Columns.FindIndex(c => c.Name == l)] = other.At(row)(r);
                }
                rows.Add([.. left0, .. kept.Select(c => row[c])]);
            }
        }
        return (joined, new(columns, rows) { InOrder = ordered && model.InOrder && other.InOrder });
    }

    internal static Stage[] StagesOf(LogicalPlan plan) => PlanBinder.Bind(plan, [SourceBinding.NewTable(NoRows)]).Stages;

    [Fact]
    public void ASubplanReadTwice_IsRunOnce_AndGivesWhatItsReadersNeed()
    {
        WithRows(new Random(1), Thousands[..500], source =>
        {
            Counting counting = new(source, times: 1);
            LogicalPlan shared = LogicalPlan.NewShared(1, LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(100))));
            LogicalPlan Part(int below) => Project(LogicalPlan.NewFilter(shared, Bin(BinaryOp.Lt, Col("I"), Int(below))), ("I", Col("I")));
            LogicalPlan plan = LogicalPlan.NewUnion(LogicalPlan.NewUnion(Part(3), Part(2), true), Part(1), true);
            foreach (EngineOptions options in (EngineOptions[])[SideBySide, new(Threads: 1)])
            {
                counting.Closed = 0;
                Assert.Equal([0, 1, 2, 0, 1, 0], Tables.Run(plan, counting, options).Select(static r => r[0]));
                Assert.Equal(1, counting.Closed);
                Assert.Equal([0], counting.Columns!); // of twelve
            }
            return 0;
        });
        // A grouping's own result is what is read again; one reader alone is no stage's end.
        LogicalPlan groups = LogicalPlan.NewShared(2, GroupBy(Scan(), [("k", Col("I"))], [("n", Agg(AggKind.Len, null))], inOrder: false));
        Assert.Equal(2, StagesOf(LogicalPlan.NewUnion(groups, groups, true)).Length);
        Assert.Single(StagesOf(LogicalPlan.NewShared(3, LogicalPlan.NewFilter(Scan(), Col("B")))));
    }

    [Fact]
    public void ALimitOfOneSideOfAUnion_EndsThatSideAlone()
    {
        Row[] rows = Thousands[..1000];
        WithRows(new Random(2), rows, source =>
        {
            LogicalPlan few = Project(LogicalPlan.NewLimit(Scan(), 1, 2), ("I", Col("I"))), last = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(998))), ("I", Col("I")));
            Assert.Equal([1, 2, 998, 999], Tables.Run(LogicalPlan.NewUnion(few, last, true), source, SideBySide).Select(static r => r[0]));
            // One of both ends the stage: the right side is not opened.
            Counting counting = new(source, times: 1);
            Assert.Equal([1, 2, 0], Tables.Run(LogicalPlan.NewLimit(LogicalPlan.NewUnion(few, Project(Scan(), ("I", Col("I"))), true), 0, 3), counting, SideBySide).Select(static r => r[0]));
            Assert.Equal(2, counting.Closed);
            counting.Closed = 0;
            Assert.Equal([1, 2], Tables.Run(LogicalPlan.NewLimit(LogicalPlan.NewUnion(few, last, true), 0, 2), counting, SideBySide).Select(static r => r[0]));
            Assert.Equal(1, counting.Closed);
            return 0;
        });
    }

    /// <summary>
    /// Limits before, between and behind steps that leave rows out, over one source and several, in stages of every kind of end: by several threads
    /// the rows are those one thread gives, and the threads have a part in it, also where more comes behind the limit.
    /// </summary>
    [Fact]
    public void LimitsAreRunByTheThreads_WithTheRowsOneThreadGives()
    {
        Row[] rows = [.. Enumerable.Range(0, 30_000).Select(static i => OfNumber(i) with { L = i * 7919L % 10_007, T = i % 5 == 0 ? null : $"a text too long for a view {i % 300}" })];
        WithRows(new Random(12), rows, source =>
        {
            LogicalPlan some = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("L"), Int(3000))), rare = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("L"), Int(4)));
            LogicalPlan made = Project(some, ("x", Bin(BinaryOp.Add, Col("L"), Col("L"))), ("T", Col("T")), ("I", Col("I")));
            LogicalPlan keys = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(900))), ("k", Col("L")));
            LogicalPlan joined = Join(Scan(), keys, Col("L"), Col("k"), JoinKind.Inner);
            LogicalPlan Limit(LogicalPlan plan, long offset, uint count) => LogicalPlan.NewLimit(plan, offset, count);
            foreach (var (name, plan, shared) in ((string, LogicalPlan, bool?)[])
                     [
                         ("rows as they come", Limit(Scan(), 1500, 20_000), null), // pieces of the source, where they are large and need no other layout: nothing for a thread to do
                         ("computed", Limit(Project(Scan(), ("x", Bin(BinaryOp.Add, Col("L"), Col("L")))), 0, 20_000), true),
                         ("computed, some skipped", Limit(Project(Scan(), ("x", Bin(BinaryOp.Add, Col("L"), Col("L")))), 2100, 20_000), true),
                         ("behind a filter", Limit(some, 700, 7000), true),
                         ("behind a filter, few", Limit(some, 0, 10), true),
                         ("behind a filter, more than there are", Limit(rare, 3, 5000), true),
                         ("behind a filter, all skipped", Limit(rare, 5000, 10), true),
                         ("computed behind a filter and the limit", Project(Limit(made, 30, 6000), ("y", Bin(BinaryOp.Add, Col("x"), Col("x"))), ("T", Col("T"))), true),
                         ("behind a join", Limit(joined, 400, 1500), true),
                         ("before a filter", LogicalPlan.NewFilter(Limit(Scan(), 100, 25_000), Bin(BinaryOp.Lt, Col("L"), Int(3000))), true),
                         ("before a filter and behind it", Limit(LogicalPlan.NewFilter(Limit(Scan(), 100, 25_000), Bin(BinaryOp.Lt, Col("L"), Int(3000))), 50, 4000), true),
                         ("behind, and a filter behind that", LogicalPlan.NewFilter(Limit(some, 10, 6000), Bin(BinaryOp.Lt, Col("L"), Int(500))), true),
                         ("grouped", GroupBy(Limit(Scan(), 11, 25_000), [("T", Col("T"))], [("n", Agg(AggKind.Len, null)), ("s", Agg(AggKind.Sum, Col("L")))], inOrder: true), true),
                         ("grouped behind a filter", GroupBy(Limit(some, 11, 6000), [("T", Col("T"))], [("n", Agg(AggKind.Len, null)), ("s", Agg(AggKind.Sum, Col("L")))], inOrder: true), true),
                         ("counted behind a filter", Project(Limit(some, 11, 6000), ("n", Agg(AggKind.Len, null))), true),
                         ("distinct behind a filter", Distinct(Project(Limit(some, 11, 6000), ("T", Col("T"))), null, DistinctKeep.First, true), true),
                         ("the least of those behind a filter", Limit(Sort(Limit(some, 11, 6000), (Col("L"), false, true), (Col("I"), false, true)), 0, 10), true),
                         ("computed from what was, behind", LogicalPlan.NewFilter(Project(Limit(made, 30, 6000), ("y", Bin(BinaryOp.Add, Col("x"), Col("x"))), ("i", Col("I")), ("x", Col("x")), ("T", Col("T"))), Bin(BinaryOp.Lt, Col("x"), Int(900))), true),
                         ("two limits, a filter between", Limit(LogicalPlan.NewFilter(Limit(some, 10, 6000), Bin(BinaryOp.Lt, Col("L"), Int(2000))), 20, 3000), true),
                         ("three limits, and grouped", GroupBy(Limit(LogicalPlan.NewFilter(Limit(LogicalPlan.NewFilter(Limit(some, 1, 8000), Bin(BinaryOp.Lt, Col("L"), Int(2500))), 2, 5000), Bin(BinaryOp.Lt, Col("L"), Int(2000))), 3, 3000), [("T", Col("T"))], [("n", Agg(AggKind.Len, null))], inOrder: true), true),
                         ("joined behind it", Join(Limit(some, 10, 6000), keys, Col("L"), Col("k"), JoinKind.Left), true),
                         ("kept by a join behind it", Join(Limit(some, 10, 6000), keys, Col("L"), Col("k"), JoinKind.Semi), true),
                         ("behind a join, and a filter behind that", LogicalPlan.NewFilter(Limit(joined, 40, 1500), Bin(BinaryOp.Lt, Col("L"), Int(500))), true),
                         ("numbered, and a filter behind that", LogicalPlan.NewFilter(Limit(LogicalPlan.NewFilter(LogicalPlan.NewWithRowIndex(Scan(), "at", null), Bin(BinaryOp.Lt, Col("L"), Int(3000))), 10, 6000), Bin(BinaryOp.Lt, Col("L"), Int(500))), true),
                         ("of the first half of a union", LogicalPlan.NewUnion(Limit(some, 10, 5000), rare, true), true),
                         ("read twice, a filter behind it once", LogicalPlan.NewUnion(LogicalPlan.NewFilter(LogicalPlan.NewShared(1, Limit(some, 10, 5000)), Bin(BinaryOp.Lt, Col("L"), Int(500))), LogicalPlan.NewShared(1, Limit(some, 10, 5000)), true), true),
                         // What is before the limit others read too: it is not cut off, to be run once.
                         ("of rows read twice", LogicalPlan.NewUnion(LogicalPlan.NewFilter(Limit(LogicalPlan.NewFilter(LogicalPlan.NewShared(1, some), Bin(BinaryOp.Lt, Col("L"), Int(2500))), 10, 5000), Bin(BinaryOp.Lt, Col("L"), Int(500))), LogicalPlan.NewShared(1, some), true), null),
                         ("no rows", GroupBy(Limit(rare, 5000, 10), [("T", Col("T"))], [("n", Agg(AggKind.Len, null))], inOrder: true), true),
                         ("sorted behind a filter", Sort(Limit(some, 11, 6000), (Col("L"), false, true)), true),
                         ("turned round", LogicalPlan.NewReverse(Limit(some, 11, 6000)), true),
                         ("the last of the first", Limit(Limit(some, 11, 6000), -40, 30), true),
                         ("of a union", Limit(LogicalPlan.NewUnion(some, rare, true), 8000, 2000), true),
                         ("of each half", LogicalPlan.NewUnion(Limit(Scan(), 5, 15_000), Limit(Project(Scan(), [.. Tables.Schema.Fields.Select(static f => (f.Name, Col(f.Name)))]), 9000, 15_000), true), true),
                         ("numbered", Limit(LogicalPlan.NewWithRowIndex(Scan(), "at", null), 5000, 20_000), true),
                     ])
            {
                string expected = Lines(Tables.Run(plan, source, new(Threads: 1)));
                foreach (int morsel in (int[])[2048, 65_536])
                {
                    WorkWatch watch = new();
                    Assert.True(expected == Lines(Tables.Run(plan, source, new(BlockRows: 256, Threads: 6, MorselRows: morsel, BatchRows: 1000) { Work = watch })), $"{name}, morsels of {morsel}");
                    if (name == "numbered") Assert.StartsWith("5000|5000|", expected); // the rows skipped have their numbers
                    if (morsel == 2048) Assert.True(shared is null || watch.Items > 0 == shared, $"{name}: {watch.Items} items of work");
                }
            }
            return 0;
        });

        static string Lines(List<object?[]> rows) => string.Join("\n", rows.Select(static r => string.Join("|", r.Select(static v => v ?? "null"))));
    }

    /// <summary>
    /// What is up to a limit is stages of its own only for several threads, where more comes behind it than the threads can work ahead of as it
    /// is, and nobody else reads what it reads: the source is read once in every plan.
    /// </summary>
    [Fact]
    public void ALimitIsCutOff_WhereMoreComesBehindIt()
    {
        Row[] rows = [.. Enumerable.Range(0, 9000).Select(static i => OfNumber(i) with { L = i })];
        WithRows(new Random(14), rows, source =>
        {
            LogicalPlan Below(LogicalPlan plan, int most) => LogicalPlan.NewFilter(plan, Bin(BinaryOp.Lt, Col("L"), Int(most)));
            LogicalPlan Limit(LogicalPlan plan, long offset, uint count) => LogicalPlan.NewLimit(plan, offset, count);
            LogicalPlan shared = LogicalPlan.NewShared(1, Below(Scan(), 8000));
            foreach (var (plan, cut) in ((LogicalPlan, int)[])
                     [
                         (Limit(Below(Scan(), 8000), 5, 4000), 0),
                         (Sort(Limit(Below(Scan(), 8000), 5, 4000), (Col("L"), true, true)), 0),
                         (Below(Limit(Scan(), 5, 4000), 3000), 0), // the window of the rows that enter
                         (Limit(Below(Limit(Scan(), 5, 4000), 3000), 5, 2000), 0),
                         (Below(Limit(Below(Scan(), 8000), 5, 4000), 3000), 1),
                         (Limit(Below(Limit(Below(Scan(), 8000), 5, 4000), 3000), 5, 2000), 1),
                         (Below(Limit(Below(Limit(Below(Scan(), 8000), 5, 4000), 3000), 5, 2000), 1000), 2),
                         (LogicalPlan.NewUnion(Below(Limit(Below(shared, 7000), 5, 4000), 3000), shared, true), 0), // others read what is before it
                     ])
            {
                Assert.Equal(cut, Cut(PlanBinder.Bind(plan, [SourceBinding.NewTable(source)], null, null, true, true, out _, out _, out _, out _, threads: true).Stages));
                Assert.Equal(0, Cut(PlanBinder.Bind(plan, [SourceBinding.NewTable(source)], null, null, true, true, out _, out _, out _, out _).Stages));
                Counted read = new(source);
                Assert.NotEmpty(Tables.Run(plan, read, new(BlockRows: 256, Threads: 4, MorselRows: 1024)));
                Assert.Single(read.Reads);
            }
            return 0;
        });

        static int Cut(Stage[] stages) => stages.SelectMany(static s => s.Pipelines).Sum(static p => p.Entry is LimitedInput limited ? 1 + Cut(limited.Input) : 0);
    }

    /// <summary>A row that fails its query fails it where it comes before a limit's last row, however many threads there are, and else is no one's concern.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(6)]
    public void ARowBeyondALimit_FailsNothing(int threads)
    {
        // The rows from the 40 000th on do not fit.
        Row[] rows = [.. Enumerable.Range(0, 60_000).Select(static i => OfNumber(i % 40_000 == 39_999 ? 39_999 : i % 1000))];
        WithRows(new Random(13), rows, source =>
        {
            LogicalPlan narrow = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(500))), ("s", ScalarExpr.NewCast(Col("I"), LogicalTypes.Int16, true)));
            LogicalPlan Behind(long offset, uint count) => LogicalPlan.NewFilter(LogicalPlan.NewLimit(narrow, offset, count), Bin(BinaryOp.GtEq, Col("s"), Int(0)));
            for (int round = 0; round < 5; round++)
            {
                foreach (uint count in (uint[])[1, 700, 19_000])
                    Assert.Equal((int)count, Tables.Run(LogicalPlan.NewLimit(narrow, 0, count), source, new(BlockRows: 256, Threads: threads, MorselRows: 1024)).Count);
                Assert.Throws<OverflowException>(() => Tables.Run(LogicalPlan.NewLimit(narrow, 0, 21_000), source, new(BlockRows: 256, Threads: threads, MorselRows: 1024)));
                Assert.Throws<OverflowException>(() => Tables.Run(LogicalPlan.NewLimit(narrow, 20_500, 5), source, new(BlockRows: 256, Threads: threads, MorselRows: 1024)));
                // And with more behind the limit.
                Assert.Equal(19_000, Tables.Run(Behind(0, 19_000), source, new(BlockRows: 256, Threads: threads, MorselRows: 1024)).Count);
                Assert.Equal(300, Tables.Run(LogicalPlan.NewLimit(Behind(0, 21_000), 0, 300), source, new(BlockRows: 256, Threads: threads, MorselRows: 1024)).Count);
                Assert.Throws<OverflowException>(() => Tables.Run(Behind(0, 21_000), source, new(BlockRows: 256, Threads: threads, MorselRows: 1024)));
                // Of the rows a thread works through together some are enough, and one behind them fails.
                Assert.Equal(19_700, Tables.Run(LogicalPlan.NewLimit(narrow, 0, 19_700), source, new(BlockRows: 256, Threads: threads, MorselRows: 61_440)).Count);
                // A value of a row skipped is worked out where it is made before the limit.
                LogicalPlan all = Project(Scan(), ("s", ScalarExpr.NewCast(Col("I"), LogicalTypes.Int16, true)));
                Assert.Throws<OverflowException>(() => Tables.Run(LogicalPlan.NewLimit(all, 45_000, 5), source, new(BlockRows: 256, Threads: threads, MorselRows: 1024)));
                Assert.Equal(5, Tables.Run(Project(LogicalPlan.NewLimit(Scan(), 45_000, 5), ("s", ScalarExpr.NewCast(Col("I"), LogicalTypes.Int16, true))), source, new(BlockRows: 256, Threads: threads, MorselRows: 1024)).Count);
            }
            return 0;
        });
    }

    [Fact]
    public void AUnionWidensNumbers_AndMatchesSingleColumnsByPlace()
    {
        Row[] rows = [OfNumber(5), OfNumber(-1)];
        WithRows(new Random(3), rows, source =>
        {
            LogicalPlan plan = LogicalPlan.NewUnion(Project(Scan(), ("a", Agg(AggKind.Len, null))), Project(Scan(), ("b", Col("I"))), true);
            Assert.Equal([2L, 5L, -1L], Tables.Run(plan, source).Select(static r => Convert.ToInt64(r[0])));
            return 0;
        });
    }

    /// <summary>The row kept of equal ones is the input's first, with its own bits, whichever thread saw it.</summary>
    [Fact]
    public void ADistinctKeepsRowsAsTheyAre()
    {
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(static i => new Row(i, null, null, null, null, i % 3 == 0 ? -0.0 : i % 3 == 1 ? 0.0 : double.NaN, null, i % 2 == 0 ? "a text too long for a view" : "short", null, null, null, null))];
        for (int round = 0; round < 20; round++)
        {
            WithRows(new Random(round), rows, source =>
            {
                foreach (bool inOrder in (bool[])[true, false])
                {
                    List<object?[]> kept = [.. Tables.Run(Project(Distinct(Scan(), ["D", "V"], DistinctKeep.First, inOrder), ("I", Col("I")), ("D", Col("D"))), source, SideBySide).OrderBy(static r => r[0])];
                    Assert.Equal([0, 1, 2, 5], kept.Select(static r => r[0]));
                    Assert.Equal([true, false, true, true], kept.Select(static r => double.IsNegative((double)r[1]!)));
                }
                // Keys no one reads, and no column read at all.
                Assert.Equal([4u], Tables.Run(Project(Distinct(Scan(), ["D", "V"], DistinctKeep.Any, false), ("n", Agg(AggKind.Len, null))), source, SideBySide).Single().Select(static v => Convert.ToUInt32(v)));
                Assert.Equal(["a text too long for a view", "short"], Tables.Run(Distinct(Project(Scan(), ("V", Col("V"))), null, DistinctKeep.Any, false), source, SideBySide).Select(static r => r[0]).Order());
                return 0;
            });
        }
    }

    [Fact]
    public void RowNumbers_EndAtTheirType_AndCountOnlyTheRowsThatEnter()
    {
        WithRows(new Random(4), Thousands[..300], source =>
        {
            LogicalPlan numbered = LogicalPlan.NewWithRowIndex(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(290))), "n", null);
            Assert.Equal(Enumerable.Range(0, 10).Select(static i => (object)(uint)i), Tables.Run(Project(numbered, ("n", Col("n"))), source, SideBySide).Select(static r => r[0]!));
            LogicalPlan From(uint first) => Project(LogicalPlan.NewWithRowIndex(Scan(), "n", FSharpOption<uint>.Some(first)), ("n", Col("n")));
            Assert.Equal(uint.MaxValue, Tables.Run(From(uint.MaxValue - 299), source, SideBySide)[^1][0]);
            Assert.Contains("is outside the range of UInt32", Assert.Throws<OverflowException>(() => Tables.Run(From(uint.MaxValue - 298), source, SideBySide)).Message);
            return 0;
        });
        Assert.Contains("keeping none", Assert.Throws<UnsupportedPlanException>(() => StagesOf(Distinct(Scan(), null, DistinctKeep.None, true))).Message);
        Assert.Contains("the last", Assert.Throws<UnsupportedPlanException>(() => StagesOf(Distinct(Scan(), ["I"], DistinctKeep.Last, true))).Message);
    }

    /// <summary>A failure, or a consumer that leaves, while rows kept for others are there: all is let go (the leak check looks).</summary>
    [Fact]
    public void ARunThatEndsEarly_LetsGoOfTheRowsKept()
    {
        Row[] rows = [.. Enumerable.Range(0, 5000).Select(static i => new Row(i, i < 4000 ? 1 : int.MaxValue + (long)i, null, null, null, null, null, "a text too long for a view", null, null, null, null))];
        WithRows(new Random(5), rows, source =>
        {
            LogicalPlan shared = LogicalPlan.NewShared(1, LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(0))));
            LogicalPlan failing = Project(shared, ("x", ScalarExpr.NewCast(Col("L"), LogicalTypes.Int32, true)));
            LogicalPlan plan = LogicalPlan.NewUnion(Project(shared, ("x", ScalarExpr.NewCast(Col("I"), LogicalTypes.Int32, true))), failing, true);
            Assert.Throws<OverflowException>(() => Tables.Run(plan, source, SideBySide));
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], SideBySide with { BatchRows = 1 }).Execute();
            using RecordBatch first = stream.ReadNextRecordBatch()!;
            Assert.True(first.Length > 0);
            return 0;
        });
    }

    internal static LogicalPlan Join(LogicalPlan left, LogicalPlan right, ScalarExpr l, ScalarExpr r, JoinKind kind, bool nullsEqual = false) =>
        LogicalPlan.NewJoin(left, right, ListModule.OfArray([l]), ListModule.OfArray([r]), kind, null, JoinKeyCoalescing.KeepBoth, nullsEqual, true);

    /// <summary>A build side without rows leaves nothing of an inner or a semi join: the other side is not opened. Left and anti joins keep it.</summary>
    [Fact]
    public void AnEmptyBuildSide_SparesTheOtherSide()
    {
        WithRows(new Random(6), Thousands[..500], source =>
        {
            Counting probed = new(source, times: 1);
            LogicalPlan none = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(0))), other = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(1), Tables.Schema);
            foreach (var (kind, rows) in ((JoinKind, int)[])[(JoinKind.Inner, 0), (JoinKind.Semi, 0), (JoinKind.Left, 500), (JoinKind.Anti, 500)])
            {
                probed.Closed = 0;
                using IBatchStream stream = CompiledQuery.Create(Join(other, none, Col("I"), Col("I"), kind), [SourceBinding.NewTable(source), SourceBinding.NewTable(probed)], SideBySide).Execute();
                int count = 0;
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    using (batch) count += batch.Length;
                }
                Assert.Equal((rows, rows == 0 ? 0 : 1), (count, probed.Closed));
            }
            return 0;
        });
    }

    /// <summary>One row beside each, as scalar subqueries are attached: by a constant key.</summary>
    [Fact]
    public void AConstantKey_AttachesARow()
    {
        WithRows(new Random(7), Thousands[..300], source =>
        {
            LogicalPlan total = Project(Scan(), ("n", Agg(AggKind.Count, Col("I"))));
            List<object?[]> rows = Tables.Run(Project(Join(Scan(), total, Int(1), Int(1), JoinKind.Left), ("I", Col("I")), ("n", Col("n"))), source, SideBySide);
            Assert.Equal(300, rows.Count);
            Assert.All(rows, static r => Assert.Equal(300u, r[1]));
            return 0;
        });
    }

    [Fact]
    public void KeysOfTwoNumberTypes_AreEqualByValue()
    {
        Row[] rows = [new(3, -1, 3, uint.MaxValue, null, null, null, null, null, null, null, 3m), new(-1, uint.MaxValue, -1, 3, null, null, null, null, null, null, null, 2.5m)];
        WithRows(new Random(8), rows, source =>
        {
            LogicalPlan Pairs(ScalarExpr l, ScalarExpr r) => Project(Join(Scan(), Scan(), l, r, JoinKind.Inner), ("l", Col("I")), ("r", Col("I_right")));
            Assert.Equal([[3, 3], [-1, -1]], Tables.Run(Pairs(Col("I"), Col("S")), source));
            Assert.Equal([[3, -1]], Tables.Run(Pairs(Col("I"), Col("U")), source)); // -1 is no 4294967295
            Assert.Equal([[-1, 3]], Tables.Run(Pairs(Col("L"), Col("U")), source)); // both 4294967295
            Assert.Equal([[3, 3]], Tables.Run(Pairs(Col("I"), Col("M")), source));
            Assert.Equal([[3, 3]], Tables.Run(Pairs(ScalarExpr.NewCast(Col("I"), LogicalTypes.UInt64, false), Col("S")), source));
            Assert.Contains("Join: keys of int32 and double", Assert.Throws<UnsupportedPlanException>(() => Tables.Run(Pairs(Col("I"), Col("D")), source)).Message);
            return 0;
        });
    }

    /// <summary>The last few rows of a sort are chosen as they come, like the first: tied rows, nulls and all, whichever thread saw them; of more, or of what is no longer the sort's rows, all are sorted.</summary>
    [Fact]
    public void TheLastRowsOfASort_AreChosenAsTheyCome()
    {
        Assert.Equal((true, 1), Chosen(LogicalPlan.NewLimit(Sort(Scan(), (Col("I"), false, false)), -5, 5)));
        Assert.Equal((true, 2), Chosen(LogicalPlan.NewLimit(Sort(Scan(), (Col("I"), false, false)), -5, 1)));
        Assert.Equal((false, 2), Chosen(LogicalPlan.NewLimit(Sort(Scan(), (Col("I"), false, false)), -100_000, 100_000)));
        Assert.Equal((false, 2), Chosen(LogicalPlan.NewLimit(LogicalPlan.NewFilter(Sort(Scan(), (Col("I"), false, false)), Bin(BinaryOp.Gt, Col("I"), Int(3))), -5, 5)));

        Row[] rows = [.. Enumerable.Range(0, 20_000).Select(static i => new Row(i, i % 11 == 0 ? null : i * 7919 % 13, null, null, null, null, null, i % 17 == 0 ? null : $"t{i % 5}", null, null, null, null))];
        WithRows(new Random(12), rows, source =>
        {
            foreach (string key in (string[])["L", "V"])
            {
                foreach (bool descending in (bool[])[false, true])
                {
                    foreach (bool nullsLast in (bool[])[false, true])
                    {
                        LogicalPlan sorted = Project(Sort(Scan(), (Col(key), descending, nullsLast)), ("I", Col("I")));
                        foreach (EngineOptions options in (EngineOptions[])[EngineOptions.Default with { Threads = 1 }, SideBySide])
                        {
                            List<object?[]> all = Tables.Run(sorted, source, options);
                            Assert.Equal(all.TakeLast(300), Tables.Run(LogicalPlan.NewLimit(sorted, -300, 300), source, options));
                            Assert.Equal(all.TakeLast(7).Take(2), Tables.Run(LogicalPlan.NewLimit(sorted, -7, 2), source, options));
                        }
                    }
                }
            }
            return 0;
        });

        // Whether the sort keeps few rows, and the stages before the last.
        static (bool, int) Chosen(LogicalPlan plan)
        {
            var stages = Kaminari.Inazuma.Binding.PlanBinder.Bind(plan, [SourceBinding.NewTable(NoRows)]).Stages;
            return (stages.Select(static s => s.Sink).OfType<SortSink>().Single().Merges, stages.Count(static s => s.Sink is not null));
        }
    }

    /// <summary>A few rows joined with a large side do not hold its memory; a failure or an early end lets go of the table (the leak check looks).</summary>
    [Fact]
    public void FewRowsOfAJoin_DoNotHoldTheBuildSide()
    {
        string text = new('x', 1000);
        Row[] rows = [.. Enumerable.Range(0, 4000).Select(i => new Row(i, i, null, null, null, null, null, text, null, null, null, null))];
        WithRows(new Random(9), rows, source =>
        {
            LogicalPlan few = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(10))), ("k", Col("I"))), all = Project(Scan(), ("I", Col("I")), ("V", Col("V")));
            using IBatchStream stream = CompiledQuery.Create(Join(few, all, Col("k"), Col("I"), JoinKind.Inner), [SourceBinding.NewTable(source)], SideBySide with { BatchRows = 4000 }).Execute();
            using RecordBatch batch = stream.ReadNextRecordBatch()!;
            Assert.Equal(10, batch.Length);
            Assert.InRange(batch.Column(2).Data.Buffers.Skip(2).Sum(static b => (long)b.Length), 10_000, 500_000); // of 4 MB
            // Every key many times: a consumer that leaves stops the pairs being made.
            LogicalPlan product = Join(all, all, Int(1), Int(1), JoinKind.Inner);
            using IBatchStream left = CompiledQuery.Create(product, [SourceBinding.NewTable(source)], SideBySide).Execute();
            using RecordBatch first = left.ReadNextRecordBatch()!;
            Assert.Equal(20_000, Tables.Run(LogicalPlan.NewLimit(product, 0, 20_000), source, SideBySide).Count);
            return 0;
        });
    }

    /// <summary>A full join in order: the left rows as in a left join, then the right ones without a match, in theirs; and a cross join.</summary>
    [Fact]
    public void AFullJoin_EndsWithTheRightRowsAlone()
    {
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(OfNumber)];
        WithRows(new Random(10), rows, source =>
        {
            LogicalPlan low = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(2000))), ("a", Col("I"))), high = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(1000))), ("b", Col("I")));
            for (int round = 0; round < 10; round++)
            {
                List<object?[]> joined = Tables.Run(Join(low, high, Col("a"), Col("b"), JoinKind.Full), source, SideBySide);
                Assert.Equal(Enumerable.Range(0, 3000).Select(static i => ((object?)(i < 2000 ? i : null), (object?)(i >= 1000 ? i : null))), joined.Select(static r => (r[0], r[1])));
            }
            LogicalPlan Cross(LogicalPlan l, LogicalPlan r) => LogicalPlan.NewJoin(l, r, ListModule.Empty<ScalarExpr>(), ListModule.Empty<ScalarExpr>(), JoinKind.Cross, null, JoinKeyCoalescing.Default, false, true);
            Assert.Equal(Enumerable.Range(0, 6000).Select(static i => ((object?)(i / 3), (object?)(2997 + i % 3))),
                Tables.Run(Cross(low, LogicalPlan.NewFilter(high, Bin(BinaryOp.GtEq, Col("b"), Int(2997)))), source, SideBySide).Select(static r => (r[0], r[1])));
            // Of 8,000,000,000 pairs a read that is cancelled makes no more.
            LogicalPlan endless = Project(Cross(Cross(low, high), Project(low, ("c", Col("a")))), ("n", Agg(AggKind.Len, null)));
            foreach (int threads in (int[])[1, 4])
            {
                using CancellationTokenSource soon = new(50);
                using IBatchStream stream = CompiledQuery.Create(endless, [SourceBinding.NewTable(source)], new(Threads: threads)).Execute();
                var watch = System.Diagnostics.Stopwatch.StartNew();
                Assert.ThrowsAny<OperationCanceledException>(() => stream.ReadNextRecordBatch(soon.Token));
                Assert.InRange(watch.Elapsed.TotalSeconds, 0, 5);
            }
            return 0;
        });
    }

    /// <summary>The side with fewer rows is built, as far as the order the plan asks for lets it be.</summary>
    [Fact]
    public void TheSmallerSideIsBuilt()
    {
        MemoryBatchSource few = new("few", SchemaOfRows, []);
        WithRows(new Random(11), Thousands[..1000], source =>
        {
            LogicalPlan small = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(1), Tables.Schema);
            Stage[] StagesOf(LogicalPlan l, LogicalPlan r, JoinKind kind, bool ordered) => PlanBinder.Bind(LogicalPlan.NewJoin(l, r, ListModule.OfArray([Col("I")]), ListModule.OfArray([Col("I")]), kind, null, JoinKeyCoalescing.KeepBoth, false, ordered),
                [SourceBinding.NewTable(source), SourceBinding.NewTable(few)]).Stages;
            bool BuildsTheFew(LogicalPlan l, LogicalPlan r, JoinKind kind, bool ordered) => StagesOf(l, r, kind, ordered) is [var first, _] && first.Pipelines[0].Source == few;
            foreach (JoinKind kind in (JoinKind[])[JoinKind.Inner, JoinKind.Left])
            {
                Assert.True(BuildsTheFew(small, Scan(), kind, false));
                // In order: the few are read first, what matches them of the others is built, and they probe that.
                Assert.True(StagesOf(small, Scan(), kind, true) is [var first, var second, var last] && first.Pipelines[0].Source == few && second.Pipelines[0].Source == source && last.Pipelines[0].Reads == 0);
                Assert.True(BuildsTheFew(Scan(), small, kind, true));
            }
            Assert.True(BuildsTheFew(small, Scan(), JoinKind.Semi, true));
            Assert.True(BuildsTheFew(small, Scan(), JoinKind.Anti, true));
            Assert.False(BuildsTheFew(small, Scan(), JoinKind.Full, false));
            return 0;
        });
    }

    /// <summary>What a group would fail with is not looked at before the group is: a limit spares it on any number of threads.</summary>
    [Fact]
    public void GroupsInOrder_AreWorkedOutAsTheyAreRead()
    {
        LogicalType wide = LogicalType.NewArrow(new Decimal128Type(38, 0));
        WithRows(new Random(16), [.. Enumerable.Range(0, 10_000).Select(OfNumber)], source =>
        {
            ScalarExpr nines = ScalarExpr.NewLiteral(LiteralValue.NewDecimal(decimal.MaxValue)), most = ScalarExpr.NewCast(nines, wide, true);
            ScalarExpr large = ScalarExpr.NewBinary(BinaryOp.Multiply, most, ScalarExpr.NewCast(Lit(LiteralValue.NewInt64(1_000_000_000)), wide, true));
            ScalarExpr value = ScalarExpr.NewConditional(Bin(BinaryOp.GtEq, Col("I"), Int(5000)), large, ScalarExpr.NewCast(Col("I"), wide, true));
            LogicalPlan groups = GroupBy(Scan(), [("k", ScalarExpr.NewConditional(Bin(BinaryOp.GtEq, Col("I"), Int(5000)), Int(5000), Col("I")))], [("s", Agg(AggKind.Sum, value))], null, true);
            foreach (int threads in (int[])[1, 4])
            {
                EngineOptions options = new(Threads: threads, BlockRows: 256, MorselRows: 512);
                Assert.Equal(Enumerable.Range(0, 10).Select(static i => (object?)i), Tables.Run(LogicalPlan.NewLimit(groups, 0, 10), source, options).Select(static r => r[0]));
                Assert.Throws<OverflowException>(() => Tables.Run(groups, source, options));
            }
            return 0;
        });
    }

    /// <summary>The first rows of a sort, of few and of many, tied ones as they came; and what is kept for them is little.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void TheFirstRowsOfASort_AreThoseOfTheWhole(int threads)
    {
        Random random = new(20);
        Row[] rows = [.. Enumerable.Range(0, 12_000).Select(i => Tables.Random(random, 0.05) with { L = i })];
        WithRows(random, rows, source =>
        {
            EngineOptions options = new(Threads: threads, BlockRows: 512, MorselRows: 2048);
            foreach (string key in (string[])["I", "T", "D", "F", "B", "M", "At", "Day", "U", "S"])
            {
                foreach (var (down, last) in ((bool, bool)[])[(false, false), (true, false), (false, true), (true, true)])
                {
                    LogicalPlan sorted = Sort(Scan(), (Col(key), down, last));
                    List<object?[]> whole = Tables.Run(sorted, source, options);
                    foreach (var (offset, count) in ((int, int)[])[(0, 1), (3, 10), (0, 3000), (0, 11_000)])
                        Assert.Equal(whole.Skip(offset).Take(count).Select(static r => r[1]), Tables.Run(LogicalPlan.NewLimit(sorted, offset, (uint)count), source, options).Select(static r => r[1]));
                }
            }
            return 0;
        });
    }

    [Fact]
    public void ALimitTellsTheSortBeneathIt_AndNoOther()
    {
        WithRows(new Random(21), [.. Enumerable.Range(0, 100).Select(OfNumber)], source =>
        {
            LogicalPlan sorted = Sort(Scan(), (Col("I"), false, true)), none = LogicalPlan.NewSort(LogicalPlan.NewFilter(sorted, Bin(BinaryOp.Gt, Col("I"), Int(10))), ListModule.Empty<SortOrder>());
            Assert.Equal([11, 12, 13, 14, 15], Tables.Run(LogicalPlan.NewLimit(none, 0, 5), source).Select(static r => r[0]));
            foreach (uint count in (uint[])[1, 5, uint.MaxValue]) Assert.Empty(Tables.Run(LogicalPlan.NewLimit(sorted, long.MaxValue, count), source));
            // A key of nulls alone, behind one that needs a comparison.
            Assert.Equal(100, Tables.Run(Sort(Scan(), (Col("V"), false, true), (Lit(LiteralValue.NewNull(LogicalTypes.Null)), false, true)), source).Count);
            return 0;
        });
    }

    /// <summary>A side that is one row for certain is built, whatever its input is estimated at.</summary>
    [Fact]
    public void ARowOfAggregates_IsBuilt()
    {
        MemoryBatchSource rows = new("rows", SchemaOfRows, []);
        LogicalPlan one = Project(Scan(), ("n", Agg(AggKind.Count, Col("I")))), some = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(5)));
        foreach (LogicalPlan right in (LogicalPlan[])[WithColumns(one, ("k", Int(1))), LogicalPlan.NewLimit(Project(Scan(), ("k", Col("I"))), 3, 1)])
        {
            Stage[] stages = PlanBinder.Bind(LogicalPlan.NewJoin(some, right, ListModule.OfArray([Col("I")]), ListModule.OfArray([Col("k")]), JoinKind.Left, null, JoinKeyCoalescing.KeepBoth, false, false), [SourceBinding.NewTable(rows)]).Stages;
            Assert.Contains(stages[^1].Pipelines, static p => p.Source is not null && p.Probe is not null);
        }
    }

    /// <summary>Forty joins of a shared plan with itself: each estimated once.</summary>
    [Fact]
    public void NestedSharedJoins_AreBoundInTime()
    {
        LogicalPlan plan = Scan();
        for (int k = 0; k < 40; k++)
        {
            LogicalPlan shared = LogicalPlan.NewShared(1000 + k, plan);
            plan = Join(shared, shared, Col("I"), Col("I"), JoinKind.Semi);
        }
        var watch = System.Diagnostics.Stopwatch.StartNew();
        PlanBinder.Bind(plan, [SourceBinding.NewTable(new MemoryBatchSource("rows", SchemaOfRows, []))]);
        Assert.InRange(watch.Elapsed.TotalSeconds, 0, 10);
    }

    /// <summary>The same of a struct read above them all: its field is found through every one, and read at the table alone.</summary>
    [Fact]
    public void AFieldReadBeyondNestedSharedJoins_IsReadAtTheTable()
    {
        Schema schema = new([new Field("I", Int32Type.Default, true), new Field("s", new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]), true)], null);
        MemoryBatchSource source = new("rows", schema, []);
        LogicalPlan plan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), ((ILogicalTableSource)source).Schema);
        for (int k = 0; k < 40; k++)
        {
            LogicalPlan shared = LogicalPlan.NewShared(1000 + k, plan);
            plan = Join(shared, shared, Col("I"), Col("I"), JoinKind.Semi);
        }
        plan = Project(plan, ("a", ScalarExpr.NewFunction(ScalarFunction.StructFieldByName, ListModule.OfArray([Col("s"), ScalarExpr.NewLiteral(LiteralValue.NewString("a"))]), LogicalType.NewArrow(Int32Type.Default))));
        var watch = System.Diagnostics.Stopwatch.StartNew();
        LogicalPlan now = Kaminari.Samidare.IR.Passes.FieldReads.apply(plan);
        Assert.IsType<ScalarExpr.Column>(((LogicalPlan.Project)now).projections.Head.Item2);
        PlanBinder.Bind(plan, [SourceBinding.NewTable(source)]);
        Assert.InRange(watch.Elapsed.TotalSeconds, 0, 10);
    }

    /// <summary>The one key column of a full join has the values of both sides, in a type that holds them.</summary>
    [Fact]
    public void AFullJoinsKeyColumn_HoldsBothTypes()
    {
        Row[] rows = [new(3, 1L << 40, null, null, null, null, null, null, null, null, null, 1.5m), new(7, 3, null, null, null, null, null, null, null, null, null, 7m)];
        WithRows(new Random(12), rows, source =>
        {
            LogicalPlan Full(ScalarExpr l, ScalarExpr r) => LogicalPlan.NewJoin(Project(Scan(), ("k", l)), Project(Scan(), ("k", r)), ListModule.OfArray([Col("k")]), ListModule.OfArray([Col("k")]), JoinKind.Full, null, JoinKeyCoalescing.Coalesce, false, true);
            Assert.Equal([3L, 7L, 1L << 40], Tables.Run(Full(Col("I"), Col("L")), source).Select(static r => r[0]));
            LogicalType tenths = LogicalType.NewArrow(new Decimal128Type(12, 1));
            Assert.Equal([3m, 7m, 1.5m], Tables.Run(Full(ScalarExpr.NewCast(Col("I"), LogicalType.NewArrow(new Decimal128Type(10, 0)), true), ScalarExpr.NewCast(Col("M"), tenths, true)), source).Select(static r => r[0]));
            // A decimal with an integer, either way.
            Assert.Equal([1.5m, 7m, 3m], Tables.Run(Full(ScalarExpr.NewCast(Col("M"), tenths, true), Col("I")), source).Select(static r => r[0]));
            Assert.Equal([3m, 7m, 1.5m], Tables.Run(Full(Col("I"), ScalarExpr.NewCast(Col("M"), tenths, true)), source).Select(static r => r[0]));
            Assert.Equal([1.5m, 7m, (decimal)(1L << 40), 3m], Tables.Run(Full(ScalarExpr.NewCast(Col("M"), tenths, true), Col("L")), source).Select(static r => r[0]));
            return 0;
        });
    }

    /// <summary>Rows of the built side that come after the probes, each then with many of a second join: as few at a time as the probes'.</summary>
    [Fact]
    public void RowsWithoutAMatch_AreTakenAFewAtATime()
    {
        WithRows(new Random(13), Thousands[..2000], source =>
        {
            LogicalPlan none = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(-1))), ("a", Col("I"))), some = Project(LogicalPlan.NewLimit(Scan(), 0, 150), ("b", Col("I"))), many = Project(Scan(), ("c", Col("I")));
            LogicalPlan pairs = LogicalPlan.NewJoin(Join(none, some, Col("a"), Col("b"), JoinKind.Full), many, ListModule.Empty<ScalarExpr>(), ListModule.Empty<ScalarExpr>(), JoinKind.Cross, null, JoinKeyCoalescing.Default, false, true);
            foreach (int threads in (int[])[1, 4])
            {
                List<object?[]> rows = Tables.Run(pairs, source, new(Threads: threads, BlockRows: 256, MorselRows: 1024));
                Assert.Equal(300_000, rows.Count);
                Assert.Equal(Enumerable.Range(0, 300_000).Select(static i => i / 2000), rows.Select(static r => (int)r[1]!).Select(Rank(rows)));
            }
            return 0;

            // The places of the values of b, in the order they come.
            static Func<int, int> Rank(List<object?[]> rows)
            {
                Dictionary<int, int> places = [];
                foreach (object?[] row in rows) places.TryAdd((int)row[1]!, places.Count);
                return b => places[b];
            }
        });
    }

    /// <summary>Cancelled once its rows are there, while they are handed on, a read fails: the threads ahead of it have stopped halfway.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void AReadCancelledAtItsEnd_Fails(int threads)
    {
        WithRows(new Random(15), [.. Enumerable.Range(0, 5000).Select(OfNumber)], source =>
        {
            EngineOptions options = new(Threads: threads, BlockRows: 256, MorselRows: 512);
            var (stages, schema) = PlanBinder.Bind(Project(Scan(), ("I", Col("I"))), [SourceBinding.NewTable(source)]);
            using CancellationTokenSource cancelled = new();
            using CancellingSink sink = new(schema, cancelled);
            using StageRun run = new(stages[0], new SharedRows?[1], sink, options);
            Assert.ThrowsAny<OperationCanceledException>(() =>
            {
                while (sink.Rows == 0) run.StepAsync(false, cancelled.Token).GetAwaiter().GetResult();
            });
            Assert.True(sink.Rows > 0);
            return 0;
        });
    }

    internal sealed class CancellingSink(Schema schema, CancellationTokenSource cancelled) : IOrderedSink, IDisposable
    {
        public int Rows { get; private set; }

        public Schema Schema => schema;

        public void Append(RecordBatch piece)
        {
            using (piece) Take(piece.Length);
        }

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => Take(length);

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true) => Take(kept);

        private void Take(int rows)
        {
            Rows += rows;
            cancelled.Cancel();
        }

        public void Dispose() { }
    }

    /// <summary>A read cancelled at any moment fails, or gives rows that are all there, and so do the next ones.</summary>
    [Fact]
    public void ACancelledRead_LosesNoRows()
    {
        Row[] rows = [.. Enumerable.Range(0, 20_000).Select(OfNumber)];
        WithRows(new Random(14), rows, source =>
        {
            LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(0))), ("I", Col("I")));
            int cancelled = 0, whole = 0;
            for (int round = 0; round < 400; round++)
            {
                using CancellationTokenSource source1 = new();
                using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(Threads: 1 + round % 4, BlockRows: 256, MorselRows: 512, BatchRows: 512)).Execute();
                using Barrier start = new(2);
                int spins = round * 13 % 3000;
                Thread canceller = new(() =>
                {
                    start.SignalAndWait();
                    Thread.SpinWait(spins);
                    source1.Cancel();
                });
                canceller.Start();
                start.SignalAndWait();
                int next = 0;
                try
                {
                    for (bool first = true; stream.ReadNextRecordBatch(first ? source1.Token : default) is { } batch; first = false)
                    {
                        using (batch)
                        {
                            foreach (int? value in (Int32Array)batch.Column(0)) Assert.Equal(next++, value);
                        }
                    }
                    Assert.Equal(20_000, next);
                    whole++;
                }
                catch (OperationCanceledException)
                {
                    cancelled++;
                }
                canceller.Join();
            }
            Assert.True(cancelled > 0 && whole > 0, $"{cancelled} cancelled, {whole} whole");
            return 0;
        });
    }

    internal static Schema SchemaOfRows => new([.. Tables.Schema.Fields.Select(static f => new Field(f.Name, ((LogicalType.Arrow)f.DataType).arrowType, true))], null);

    /// <summary>
    /// Rows a stage kept, fewer than a morsel's: the next one's threads each get some of them, also where it gathers its own in their order (a join's build side); the
    /// result's stage gets them at once, for its reader would copy small pieces into one.
    /// </summary>
    [Fact]
    public void FewRowsOfAStage_AreSeveralThreadsWork_AlsoWhereTheyStayInOrder()
    {
        Row[] rows = [.. Enumerable.Range(0, 40_000).Select(static i => new Row(i, i, null, null, null, null, $"row {i}", null, null, null, null, null))];
        LogicalPlan kept = LogicalPlan.NewShared(1, LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(0))));
        LogicalPlan plan = Join(kept, Project(kept, ("J", Col("I")), ("U", Col("T"))), Col("I"), Col("J"), JoinKind.Inner);
        using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch whole = builder.ExportBatch();
        WorkWatch keeping = new(), joining = new();
        MemoryBatchSource source = new("rows", whole.Schema, [whole]);
        EngineOptions options = new(Threads: 8);
        Assert.Equal(rows.Length, Tables.Run(Project(kept, ("I", Col("I"))), source, options with { Work = keeping }).Count);
        List<object?[]> joined = Tables.Run(plan, source, options with { Work = joining });
        Assert.Equal(Enumerable.Range(0, rows.Length).Select(static i => (object?)i), joined.Select(static r => r[0]));
        Assert.All(joined, static r => Assert.Equal(r[6], r[^1]));
        // Kept by one, built by four of 10,000 rows each, and the result by one.
        Assert.True(joining.Items == 6 && keeping.Items == 1, $"{joining.Items} items of work, {keeping.Items} without the join");
    }
}
