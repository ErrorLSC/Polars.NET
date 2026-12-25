using Kaminari.Inazuma;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Inazuma.Tests;

// Shapes of sides and of plans around a merged join that random tables of a few keys do not reach.
public partial class MergeJoinTests
{
    private static LogicalPlan Project(LogicalPlan input, params (string, ScalarExpr)[] columns) => PlanTests.Project(input, columns);

    private static ScalarExpr Len => PlanTests.Agg(AggKind.Len, null);

    /// <summary>
    /// Each key once on the right, from none to four times on the left (a foreign key): every left row meets its one right row, in the
    /// left's order; also where each right row is a batch of its own, so that the right batch ends within every run of left rows, and
    /// where the result comes a row a batch.
    /// </summary>
    [Theory]
    [InlineData(1, 64, 100)]
    [InlineData(5, 64, 100)]
    [InlineData(1, 1, 1)]
    [InlineData(5, 1, 1)]
    [InlineData(5, 2, 7)]
    public void EachKeyOnceOnTheRight_GivesEachLeftRowItsOne(int threads, int rightBatchRows, int batchRows)
    {
        const int keys = 200;
        // Keys the right has not, and a null, among the left's.
        Row[] left = [.. Enumerable.Range(0, keys + 10).SelectMany(static i => Enumerable.Repeat(i, i < keys ? i % 5 : 1)).Select(static (i, at) => R(i, at)), R(null, -1)];
        Row[] right = [.. Enumerable.Range(0, keys).Select(static i => R(i, v: $"v{i}"))];
        using Made made = new();
        IBatchSource[] sources = [made.Of(left, 3, s_byI), made.Of(right, rightBatchRows, s_byI)];
        EngineOptions options = s_small with { Threads = threads, BatchRows = batchRows };
        foreach (JoinKind kind in s_kinds)
        {
            bool alone = kind.IsSemi || kind.IsAnti;
            LogicalPlan plan = Project(Join(Scan(0), Scan(1), ["I"], kind), alone ? [("I", Col("I")), ("L", Col("L"))] : [("I", Col("I")), ("L", Col("L")), ("V_r", Col("V_r"))]);
            IEnumerable<string> expected = left.Where(r => kind.IsLeft || (r.I < keys) != kind.IsAnti).Select(r => $"{r.I?.ToString() ?? "~"}|{r.L}" + (alone ? "" : r.I < keys ? $"|v{r.I}" : "|~"));
            Assert.Equal(expected, Same(plan, sources, 1, options, leansOn: [0, 1]));
        }
    }

    /// <summary>
    /// The rows of one key go on over several batches on both sides, some of the right's batches of one row and of none: every left row of
    /// the key meets every right one, in the left's order and then the right's, though the pairs are far more than a batch or a morsel
    /// holds; and a limit that ends within the key's rows gives those rows.
    /// </summary>
    [Theory]
    [InlineData(false, 1)]
    [InlineData(false, 5)]
    [InlineData(true, 1)]
    [InlineData(true, 5)]
    public void AKeyOfManyRowsOnBothSides_PairsThemAll(bool keepsUnmatched, int threads)
    {
        const int many = 300;
        Row[] left = [.. Keyed((0, 5), (1, many), (2, 5), (4, 70))], right = [.. Keyed((0, 2), (1, many), (3, 2), (4, 3))];
        // The right's batches: of a morsel's rows, of one row, of none.
        int[] sizes = [64, 0, 1, 1, 0, 64, 64, 1, 64, 0, 64];
        List<Row[]> batches = [];
        for (int at = 0, b = 0; at < right.Length; b++)
        {
            int size = Math.Min(sizes[b % sizes.Length], right.Length - at);
            batches.Add(right[at..(at + size)]);
            at += size;
        }
        using Made made = new();
        IBatchSource[] sources = [made.Of(left, 64, s_byI), made.Of([.. batches], s_byI)];
        LogicalPlan plan = Project(Join(Scan(0), Scan(1), ["I"], keepsUnmatched ? JoinKind.Left : JoinKind.Inner), ("I", Col("I")), ("L", Col("L")), ("L_r", Col("L_r")));
        List<string> expected = [.. left.SelectMany(l => right.Where(r => r.I == l.I).Select(r => $"{l.I}|{l.L}|{r.L}").DefaultIfEmpty($"{l.I}|{l.L}|~")).Where(row => keepsUnmatched || !row.EndsWith('~'))];
        Assert.Equal(many * many + 10 + 210 + (keepsUnmatched ? 5 : 0), expected.Count);
        EngineOptions options = s_small with { Threads = threads };
        Assert.True(expected.SequenceEqual(Same(plan, sources, 1, options, leansOn: [0, 1])));
        foreach (var (offset, count) in ((int, uint)[])[(0, 1), (40_000, 700), (many * many - 5, 300), (0, 64), (63, 2)])
            Assert.Equal(expected.Skip(offset).Take((int)count), Same(LogicalPlan.NewLimit(plan, offset, count), sources, 1, options, leansOn: [0, 1]));

        static IEnumerable<Row> Keyed(params (int Key, int Times)[] keys) => keys.SelectMany(static k => Enumerable.Repeat(k.Key, k.Times)).Select(static (key, at) => R(key, at));
    }

    /// <summary>
    /// Pairs of as many left rows as lie from their first to their last are not thereby each row once: a left row with two right
    /// rows and one with none, then one with its one, are three pairs of the rows 0, 0 and 2. The left column read by them is the
    /// first row's value twice and the third's, not the three rows as they lie.
    /// </summary>
    [Fact]
    public void ALeftRowTwiceAndTheNextNotAtAll_AreNotReadAsTheRowsLie()
    {
        using Made made = new();
        // A right row behind the last match: the rows of 3 are known to end, and the three pairs are made at once.
        IBatchSource[] sources = [made.Of([R(1, t: "a"), R(2, t: "b"), R(3, t: "c")], 64, s_byI), made.Of([R(1), R(1), R(3), R(4)], 64, s_byI)];
        Assert.Equal(["a", "a", "c"], Same(Project(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), ("T", Col("T"))), sources, 1, s_small with { Threads = 1 }, leansOn: [0, 1]));
    }

    /// <summary>A side without rows, or both: no pairs, and the left rows that need no match.</summary>
    [Theory]
    [InlineData(0, 5)]
    [InlineData(5, 0)]
    [InlineData(0, 0)]
    public void ASideWithoutRows_GivesTheLeftRowsThatNeedNoMatch(int leftRows, int rightRows)
    {
        using Made made = new();
        IBatchSource[] sources = [made.Of([.. Enumerable.Range(0, leftRows).Select(static i => R(i))], 2, s_byI), made.Of([.. Enumerable.Range(0, rightRows).Select(static i => R(i))], 2, s_byI)];
        foreach (JoinKind kind in s_kinds)
        {
            foreach (int threads in (int[])[1, 5])
                Assert.Equal(kind.IsLeft || kind.IsAnti ? leftRows : 0, Same(Join(Scan(0), Scan(1), ["I"], kind), sources, 1, s_small with { Threads = threads }, leansOn: [0, 1]).Count);
        }
    }

    /// <summary>Keys that are all null match each other where the join says nulls are equal, and nothing where it does not.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void KeysAllNull_MatchWhereNullsAreEqual(bool nullsEqual)
    {
        using Made made = new();
        IBatchSource[] sources = [made.Of([.. Enumerable.Range(0, 5).Select(static i => R(null, i))], 2, s_byI), made.Of([.. Enumerable.Range(0, 4).Select(static i => R(null, i))], 3, s_byI)];
        foreach (JoinKind kind in s_kinds)
        {
            int expected = kind.IsInner ? (nullsEqual ? 20 : 0) : kind.IsLeft ? (nullsEqual ? 20 : 5) : kind.IsSemi == nullsEqual ? 5 : 0;
            Assert.Equal(expected, Same(Join(Scan(0), Scan(1), ["I"], kind, nullsEqual), sources, 1, leansOn: [0, 1]).Count);
        }
    }

    /// <summary>
    /// Two keys, nulls in the second alone: rows whose first keys are equal and whose second is null lie in the middle of the first key's
    /// rows, not at an end, and match no row (or the null ones, where nulls are equal) without the rows after them being lost.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void NullsInTheSecondKeyAlone_MatchAsTheJoinSays(bool nullsEqual, bool nullsFirst)
    {
        Random random = new(12);
        string?[] texts = [null, "a", "b", "c"];
        Row[] Sorted(int rows) => [.. Enumerable.Range(0, rows).Select(i => R(random.Next(8), i, texts[random.Next(4)]))
            .OrderBy(static r => r.I).ThenBy(r => r.T is null == nullsFirst ? 0 : 1).ThenBy(static r => r.T, StringComparer.Ordinal)];
        Row[] left = Sorted(150), right = Sorted(120);
        (string, SortKey)[] order = [("I", new SortKey()), ("T", new SortKey(false, nullsFirst))];
        using Made made = new();
        IBatchSource[] sources = [made.Of(left, 7, order), made.Of(right, 5, order)];
        int Matches(Row l) => right.Count(r => r.I == l.I && (l.T is null ? nullsEqual && r.T is null : l.T == r.T));
        foreach (JoinKind kind in s_kinds)
        {
            int expected = kind.IsInner ? left.Sum(Matches) : kind.IsLeft ? left.Sum(l => Math.Max(1, Matches(l))) : left.Count(l => Matches(l) > 0 == kind.IsSemi);
            Assert.Equal(expected, Same(Join(Scan(0), Scan(1), ["I", "T"], kind, nullsEqual), sources, 1, leansOn: [0, 1]).Count);
        }
    }

    /// <summary>
    /// Plans around a merged join, and sides that are more than a table: what reads no column of the join, or of one side only; a join
    /// merged over a merged one; sides that probe a hashed join, read what a stage gathered, or are cut by a limit; the join as the
    /// second input of a union, as the side a hashed join builds its table of, and under a numbering of its rows.
    /// </summary>
    [Theory]
    [InlineData("rows counted", 1)]
    [InlineData("a left column of rows with a match", 1)]
    [InlineData("right columns alone", 1)]
    [InlineData("a merged join merged with a third table", 2)]
    [InlineData("a merged join that keeps no order, merged with a third table", 2)]
    [InlineData("merged by the lower join's right key", 2)]
    [InlineData("merged by a left join's right key", 1)]
    [InlineData("merged by the right key of a join where nulls are equal", 1)]
    [InlineData("a filter and the right key renamed between two merges", 2)]
    [InlineData("the left key projected away between two merges", 1)]
    [InlineData("three merges, each by the key the one before added", 3)]
    [InlineData("a merged join as the right side of a merge", 2)]
    [InlineData("a side that probes a join keeping rows", 1)]
    [InlineData("a side that probes a join adding columns", 1)]
    [InlineData("a side of groups in order", 1)]
    [InlineData("a side sorted", 1)]
    [InlineData("a side of distinct rows in order", 1)]
    [InlineData("the second input of a union", 1)]
    [InlineData("the first input of a union", 1)]
    [InlineData("the build side of a hashed join", 1)]
    [InlineData("a hashed join that keeps no order beneath a join by its left key", 0)]
    [InlineData("merged by the right key of a join on a key cast", 2)]
    [InlineData("a limit on each side", 1)]
    [InlineData("rows numbered", 1)]
    public void AMergedJoinAmongOtherNodes_GivesTheHashedOnesRows(string what, int merged)
    {
        using Made made = new();
        MemoryBatchSource ordered0 = made.Random(1, 150, 0.2, s_byI), ordered1 = made.Random(2, 120, 0.2, s_byI), ordered2 = made.Random(3, 100, 0.2, s_byI);
        Random random = new(4);
        MemoryBatchSource unordered = made.Of([.. Enumerable.Range(0, 150).Select(_ => Tables.Random(random, 0.2))], 11);
        LogicalPlan joined = Join(Scan(0), Scan(1), ["I"], JoinKind.Inner);
        // A join that states no order of its rows: merged, they come in the left side's all the same, and a join above may merge by it.
        LogicalPlan Loose(JoinKind kind) => Join(Scan(0), Scan(1), ["I"], kind, ordered: false);
        LogicalPlan Slim(LogicalPlan plan, params string[] columns) => LogicalPlan.NewProject(plan, ListModule.OfSeq(columns.Select(static c => Tuple.Create(c, Col(c)))));
        foreach (int threads in (int[])[1, 5])
        {
            EngineOptions options = s_small with { Threads = threads };
            (LogicalPlan Plan, IBatchSource[] Sources, int[] LeansOn, bool Ordered) made_ = what switch
            {
                "rows counted" => (Project(joined, ("n", Len)), [ordered0, ordered1], [0, 1], true),
                "a left column of rows with a match" => (Slim(Join(Scan(0), Scan(1), ["I"], JoinKind.Semi), "T"), [ordered0, ordered1], [0, 1], true),
                "right columns alone" => (Slim(Join(Scan(0), Scan(1), ["I"], JoinKind.Left), "V_r", "L_r"), [ordered0, ordered1], [0, 1], true),
                "a merged join merged with a third table" => (Join(joined, Scan(2), ["I"], JoinKind.Left, suffix: "_c"), [ordered0, ordered1, ordered2], [0, 1, 2], true),
                "a merged join that keeps no order, merged with a third table" => (Join(Loose(JoinKind.Inner), Scan(2), ["I"], JoinKind.Left, suffix: "_c"), [ordered0, ordered1, ordered2], [0, 1, 2], false),
                "merged by the lower join's right key" => (Join(Loose(JoinKind.Inner), Scan(2), ["I_r"], JoinKind.Inner, rightKeys: ["I"], suffix: "_c"), [ordered0, ordered1, ordered2], [0, 1, 2], false),
                // Rows without a match have a null there, among the left's keys in order.
                "merged by a left join's right key" => (Join(Loose(JoinKind.Left), Scan(2), ["I_r"], JoinKind.Inner, rightKeys: ["I"], suffix: "_c"), [ordered0, ordered1, ordered2], [0, 1], false),
                "merged by the right key of a join where nulls are equal" => (Join(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner, nullsEqual: true, ordered: false), Scan(2), ["I_r"], JoinKind.Inner, rightKeys: ["I"], suffix: "_c"), [ordered0, ordered1, ordered2], [0, 1], false),
                "a filter and the right key renamed between two merges" => (Join(LogicalPlan.NewRename(LogicalPlan.NewFilter(Loose(JoinKind.Inner), ScalarExpr.NewBinary(BinaryOp.NotEq, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(1)))), ListModule.OfArray(["I_r"]), ListModule.OfArray(["K"])),
                    Scan(2), ["K"], JoinKind.Left, rightKeys: ["I"], suffix: "_c"), [ordered0, ordered1, ordered2], [0, 1, 2], false),
                // The order is known by the left key: without it nothing says how the rows come.
                "the left key projected away between two merges" => (Join(Slim(Loose(JoinKind.Inner), "I_r", "L", "V_r"), Scan(2), ["I_r"], JoinKind.Inner, rightKeys: ["I"], suffix: "_c"), [ordered0, ordered1, ordered2], [0, 1], false),
                "three merges, each by the key the one before added" => (Join(Join(Loose(JoinKind.Inner), Slim(Scan(2), "I", "T"), ["I_r"], JoinKind.Inner, ordered: false, rightKeys: ["I"], suffix: "_c"), Slim(Scan(0), "I", "V"), ["I_c"], JoinKind.Semi, rightKeys: ["I"], suffix: "_d"),
                    [ordered0, ordered1, ordered2], [0, 1, 2], false),
                "a merged join as the right side of a merge" => (Join(Scan(2), Slim(Loose(JoinKind.Inner), "I", "I_r", "V_r"), ["I"], JoinKind.Inner, rightKeys: ["I_r"], suffix: "_c"), [ordered0, ordered1, ordered2], [0, 1, 2], false),
                // A hashed join that states no order gives none: the join above is not merged by its left side's.
                "a hashed join that keeps no order beneath a join by its left key" => (Join(Join(Scan(0), Slim(Scan(2), "S", "U"), ["S"], JoinKind.Inner, ordered: false, suffix: "_c"), Scan(1), ["I"], JoinKind.Left), [ordered0, ordered1, unordered], [], false),
                "merged by the right key of a join on a key cast" => (Join(JoinOn(Scan(0), Scan(1), [ScalarExpr.NewCast(Col("I"), LogicalTypes.Int64, false)], [Col("L")], JoinKind.Inner, ordered: false), Scan(2), ["L_r"], JoinKind.Inner, rightKeys: ["L"], suffix: "_c"),
                    [ordered0, made.Random(5, 120, 0.2, [("L", new SortKey())]), made.Random(6, 100, 0.2, [("L", new SortKey())])], [0, 1, 2], false),
                "a side that probes a join keeping rows" => (Join(Join(Scan(0), Scan(2), ["S"], JoinKind.Semi), Scan(1), ["I"], JoinKind.Inner), [ordered0, ordered1, unordered], [0, 1], true),
                "a side that probes a join adding columns" => (Join(Join(Scan(0), Slim(Scan(2), "S", "U"), ["S"], JoinKind.Inner, suffix: "_c"), Scan(1), ["I"], JoinKind.Left), [ordered0, ordered1, unordered], [0, 1], true),
                "a side of groups in order" => (Join(PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [("n", Len), ("most", PlanTests.Agg(AggKind.Max, Col("L")))]), Scan(1), ["I"], JoinKind.Inner), [ordered0, ordered1], [0, 1], true),
                "a side sorted" => (Join(PlanTests.Sort(Scan(0), (Col("I"), false, true)), Scan(1), ["I"], JoinKind.Inner), [unordered, ordered1], [1], true),
                "a side of distinct rows in order" => (Join(PlanTests.Distinct(Slim(Scan(0), "I", "S"), null, DistinctKeep.First, true), Scan(1), ["I"], JoinKind.Inner), [ordered0, ordered1], [0, 1], true),
                "the second input of a union" => (LogicalPlan.NewUnion(Slim(Scan(2), "I", "L"), Slim(joined, "I", "L"), true), [ordered0, ordered1, unordered], [0, 1], true),
                "the first input of a union" => (LogicalPlan.NewUnion(Slim(joined, "I", "L"), Slim(Scan(2), "I", "L"), true), [ordered0, ordered1, unordered], [0, 1], true),
                "the build side of a hashed join" => (Join(Scan(2), Slim(joined, "S", "L_r"), ["S"], JoinKind.Inner), [ordered0, ordered1, unordered], [0, 1], true),
                "a limit on each side" => (Join(LogicalPlan.NewLimit(Scan(0), 20, 100), LogicalPlan.NewLimit(Scan(1), 0, 90), ["I"], JoinKind.Left), [ordered0, ordered1], [0, 1], true),
                "rows numbered" => (LogicalPlan.NewWithRowIndex(joined, "row", FSharpOption<uint>.None), [ordered0, ordered1], [0, 1], true),
                _ => throw new ArgumentException(what),
            };
            if (what.StartsWith("the build side")) options = options with { Build = Kaminari.Inazuma.JoinSide.Right };
            List<string> rows = Same(made_.Plan, made_.Sources, merged, options, made_.Ordered, made_.LeansOn);
            Assert.NotEmpty(rows);
            if (what == "rows numbered") Assert.All(rows.Index(), static row => Assert.StartsWith($"{row.Index}|", row.Item));
        }
    }
}
