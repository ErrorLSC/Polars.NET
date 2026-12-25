using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;

namespace Inazuma.Tests;

// Which joins merge, and what a table that says a wrong order makes of one.
public partial class MergeJoinTests
{
    /// <summary>Ascending, nulls last: by the numbers, and by two strings.</summary>
    internal static readonly (string, SortKey)[] s_byI = [("I", new SortKey())], s_byTexts = [("T", new SortKey()), ("V", new SortKey())];

    /// <summary>Blocks and morsels of a few rows, so that some hundred rows are many of each; every join hashed and every grouping too, unless a test says otherwise.</summary>
    internal static readonly EngineOptions s_small = new(BlockRows: 64, Threads: 5, MorselRows: 64, BatchRows: 100, Merge: false, Group: false);

    private static readonly JoinKind[] s_kinds = [JoinKind.Inner, JoinKind.Left, JoinKind.Semi, JoinKind.Anti];

    internal static Row R(int? i, long? l = null, string? t = null, string? v = null, short? s = null) => new(i, l, s, null, null, null, t, v, null, null, null, null);

    /// <summary>The tables of a test, whose batches go with it.</summary>
    internal sealed class Made : IDisposable
    {
        private readonly List<RecordBatch> _batches = [];

        /// <summary>Rows as they are given, in batches of <paramref name="batchRows"/>, as a table that says <paramref name="order"/> of them.</summary>
        public MemoryBatchSource Of(Row[] rows, int batchRows, (string, SortKey)[]? order = null, DeclaredOrder declared = DeclaredOrder.Check, string name = "rows") =>
            Of(rows.Length == 0 ? [[]] : [.. rows.Chunk(batchRows)], order, declared, name);

        /// <summary>The same of batches as they are given, some perhaps without rows.</summary>
        public MemoryBatchSource Of(Row[][] batches, (string, SortKey)[]? order = null, DeclaredOrder declared = DeclaredOrder.Check, string name = "rows")
        {
            int first = _batches.Count;
            foreach (Row[] rows in batches)
            {
                using ArrowRowBuilder<Row> builder = new();
                builder.AppendRange(rows);
                _batches.Add(builder.ExportBatch());
            }
            return new(name, _batches[first].Schema, _batches[first..], order, declared);
        }

        /// <summary>Random rows sorted by the engine (or not, and said to be), in batches cut at random places: <see cref="Table"/>.</summary>
        public MemoryBatchSource Random(int seed, int rows, double nulls, (string, SortKey)[] order, DeclaredOrder declared = DeclaredOrder.Check, bool sorted = true)
        {
            var (source, batches) = Table(new Random(seed), rows, nulls, order, declared, sorted);
            _batches.AddRange(batches);
            return source;
        }

        public void Dispose()
        {
            foreach (RecordBatch batch in _batches) batch.Dispose();
        }
    }

    /// <summary>A table that says an order, and that whoever leans on it is to check it, and checks nothing itself: the check of whoever leans on it (a merged join, a grouping done as its rows come) is the only one.</summary>
    internal sealed class Saying(IBatchSource rows, FSharpList<ColumnOrder> order, bool checks) : IBatchSource, ISourceOrdering
    {
        public string Name => rows.Name;
        public LogicalSchema Schema => rows.Schema;
        public FSharpList<ColumnOrder> RowOrder => order;
        public bool ChecksOrder => checks;
        public IBatchStream Open(IReadOnlyList<int> columns) => rows.Open(columns);
        public IBatchStream Open(SourceRead read) => rows.Open(read);
    }

    /// <summary>The rows of the plan merged, which are those of the plan hashed (in their order, where it has one), with as many joins merged as said.</summary>
    internal static List<string> Same(LogicalPlan plan, IBatchSource[] sources, int merged, EngineOptions? options = null, bool ordered = true, int[]? leansOn = null)
    {
        options ??= s_small;
        List<string> hashed = Rows(plan, sources, options with { Merge = false, Group = false }, 0, []), got = Rows(plan, sources, options with { Merge = true }, merged, leansOn);
        List<string> rows = [.. got];
        if (!ordered)
        {
            hashed.Sort(StringComparer.Ordinal);
            got.Sort(StringComparer.Ordinal);
        }
        Assert.True(hashed.SequenceEqual(got), $"{hashed.Count} rows hashed, {got.Count} merged; first difference at row {hashed.Zip(got).TakeWhile(static p => p.First == p.Second).Count()}\n{IrOps.Format(plan)}");
        return rows;
    }

    /// <summary>Rows by ascending numbers, two of each, a null at the end; out of order: two rows far apart change places.</summary>
    internal static Row[] Pairs(int rows, bool inOrder)
    {
        Row[] made = [.. Enumerable.Range(0, rows).Select(static i => R(i / 2, i, $"t{i % 3}")), R(null, -1)];
        if (!inOrder) (made[rows / 4], made[3 * rows / 4]) = (made[3 * rows / 4], made[rows / 4]);
        return made;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Tables that say an order their rows do not come in

    /// <summary>
    /// A table that has its order checked and whose rows do not come in it fails the join that merges by it, naming the row: whichever
    /// side it is, whatever the join gives, on one thread or several. The table says so itself, of whoever leans on its order: a sort
    /// left out or a join, and how to have the query run without it.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void ATableOutOfTheOrderItHasChecked_FailsTheJoinMergedByIt(bool leftInOrder, bool rightInOrder)
    {
        using Made made = new();
        IBatchSource[] sources = [made.Of(Pairs(400, leftInOrder), 7, s_byI, name: "left"), made.Of(Pairs(300, rightInOrder), 5, s_byI, name: "right")];
        foreach (JoinKind kind in s_kinds)
        {
            foreach (int threads in (int[])[1, 5])
            {
                InvalidDataException wrong = Assert.Throws<InvalidDataException>(() => Rows(Join(Scan(0), Scan(1), ["I"], kind), sources, s_small with { Threads = threads, Merge = true }, 1, [0, 1]));
                Assert.Equal(
                    (leftInOrder ? "Row 76 of 'right' sorts before the row above it by 'I': 38 after 112" : "Row 101 of 'left' sorts before the row above it by 'I': 50 after 150")
                    + ", while the table was said to come sorted by 'I' ascending, nulls last, and the query leans on that (a sort was left out for it, a join merges its sides by it, or groups are made as its rows come). "
                    + "Give the table with DeclaredOrder.Ignore to have the query run without it.",
                    wrong.Message);
            }
        }
    }

    /// <summary>
    /// The join checks the keys it reads itself where a side's table asks for the check: a table that checks nothing of its own is caught
    /// by the join, which names the side, the row, the key by the name its column has on that side, the order taken and the table, and
    /// says how to have the join done without it; also where the right side's key has another name than the left's.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void TheJoinChecksTheKeysItReads_WhereTheTableAsksForIt(bool leftLies, bool renamed)
    {
        using Made made = new();
        Saying Table(bool lies, string name) => new(made.Of(Pairs(400, !lies), 7, name: name), ListModule.OfArray([new ColumnOrder("I", false, Microsoft.FSharp.Core.FSharpValueOption<bool>.Some(true))]), checks: true);
        IBatchSource[] sources = [Table(leftLies, "left"), Table(!leftLies, "right")];
        LogicalPlan Joined(JoinKind kind) => renamed
            ? Join(Scan(0), LogicalPlan.NewRename(Scan(1), ListModule.OfArray(["I"]), ListModule.OfArray(["K"])), ["I"], kind, rightKeys: ["K"])
            : Join(Scan(0), Scan(1), ["I"], kind);
        foreach (JoinKind kind in s_kinds)
        {
            foreach (int threads in (int[])[1, 5])
            {
                InvalidDataException wrong = Assert.Throws<InvalidDataException>(() => Rows(Joined(kind), sources, s_small with { Threads = threads, Merge = true }, 1, [0, 1]));
                string side = leftLies ? "left" : "right", column = leftLies || !renamed ? "I" : "K";
                Assert.Equal(
                    $"Row 101 of the {side} side of a join sorts before the row above it by '{column}' (key 1 of the join): 50 after 150, while the rows were taken to come sorted by it ascending, nulls last, "
                    + $"as the table '{side}' says, and the join merges its sides by that order. Give or open the table '{side}' with DeclaredOrder.Ignore to have the join done without it.",
                    wrong.Message);
            }
        }
        // Asked for no check, the same tables are believed: the join ends, with whatever rows.
        IBatchSource[] trusted = [.. sources.Select(static s => new Saying(s, ((Saying)s).RowOrder, checks: false))];
        Assert.InRange(Rows(Joined(JoinKind.Inner), trusted, s_small with { Merge = true }, 1, [0, 1]).Count, 0, 401 * 401);
    }

    /// <summary>
    /// The check is made of the side whose table asks for it, and of no other: with one side alone checked, and that one out of
    /// order, the join fails naming it, whichever side it is. (The other side's table says its order and asks for no check: were
    /// the check made of that one, its rows in order would pass it and the join would end with whatever rows.)
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void OneSideAloneCheckedAndOutOfOrder_FailsTheJoinNamingThatSide(bool leftLies)
    {
        using Made made = new();
        Saying Table(bool lies, string name) => new(made.Of(Pairs(40, !lies), 7, name: name), ListModule.OfArray([new ColumnOrder("I", false, Microsoft.FSharp.Core.FSharpValueOption<bool>.Some(true))]), checks: lies);
        IBatchSource[] sources = [Table(leftLies, "left"), Table(!leftLies, "right")];
        foreach (int threads in (int[])[1, 5])
        {
            InvalidDataException wrong = Assert.Throws<InvalidDataException>(() => Rows(Join(Scan(0), Scan(1), ["I"], JoinKind.Left), sources, s_small with { Threads = threads, Merge = true }, 1, [0, 1]));
            Assert.StartsWith($"Row 11 of the {(leftLies ? "left" : "right")} side of a join sorts before the row above it by 'I' (key 1 of the join): 5 after 15", wrong.Message);
        }
    }

    /// <summary>The most rows a join can give of so many on each side.</summary>
    private static long AtMost(JoinKind kind, long left, long right) => kind.IsInner ? left * right : kind.IsLeft ? left * Math.Max(right, 1) : left;

    /// <summary>
    /// Tables that are trusted (as they are unless said otherwise) and whose rows come in no order: the join merged by the order they say
    /// ends, on one thread and on several, with no more rows than its sides have pairs. Which rows is anyone's guess.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void TablesTrustedWrongly_EndTheJoin(int threads)
    {
        foreach (JoinKind kind in s_kinds)
        {
            for (int seed = 0; seed < 6; seed++)
            {
                using Made made = new();
                Random random = new(54000000 + seed);
                Row[] Shuffled(int rows) => [.. Enumerable.Range(0, rows).Select(_ => R(random.Next(5) == 0 ? null : random.Next(20), random.Next(100), $"t{random.Next(4)}"))];
                Row[] left = Shuffled(300), right = Shuffled(200);
                IBatchSource[] sources = [made.Of(left, 3, s_byI, DeclaredOrder.Trust), made.Of(right, 2, s_byI, DeclaredOrder.Trust)];
                foreach (bool nullsEqual in (bool[])[false, true])
                {
                    int rows = Rows(Join(Scan(0), Scan(1), ["I"], kind, nullsEqual), sources, new(BlockRows: 64, Threads: threads, MorselRows: 64, BatchRows: 7, Merge: true), 1, [0, 1]).Count;
                    Assert.InRange(rows, 0, AtMost(kind, left.Length, right.Length));
                }
            }
        }
    }

    /// <summary>
    /// The same of random tables in batches cut anywhere, sliced, their strings in every layout, said to come in random orders of random
    /// keys: every join ends.
    /// </summary>
    [Fact]
    public void RandomTablesTrustedWrongly_EndTheJoin()
    {
        var (from, to) = Environment.GetEnvironmentVariable("INAZUMA_MERGE_TRUST_ROUNDS")?.Split('-') is [var a, var b] ? (int.Parse(a), int.Parse(b)) : (0, 300);
        long given = 0;
        for (int round = from; round < to; round++)
        {
            Random random = new(55000000 + round);
            string[] keys = s_keys[random.Next(s_keys.Length)];
            (string, SortKey)[] order = [.. keys.Select(k => (k, new SortKey(random.Next(3) == 0, random.Next(2) == 0)))];
            int[] sizes = [1, 2, 63, 64, 65, 200, 300];
            int leftRows = sizes[random.Next(sizes.Length)], rightRows = sizes[random.Next(sizes.Length)];
            var (left, leftBatches) = Table(random, leftRows, random.Next(3) * 0.2, order, DeclaredOrder.Trust, sorted: false);
            var (right, rightBatches) = Table(random, rightRows, random.Next(3) * 0.2, order, DeclaredOrder.Trust, sorted: false);
            try
            {
                JoinKind kind = s_kinds[random.Next(4)];
                LogicalPlan plan = Join(Scan(0), Scan(1), keys, kind, nullsEqual: random.Next(2) == 0, ordered: random.Next(3) > 0);
                int block = 64 << random.Next(3);
                EngineOptions options = new(BlockRows: block, Threads: random.Next(4) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows: block << random.Next(3), BatchRows: random.Next(2) == 0 ? 7 : 65536, PassRows: random.Next(2) == 0 ? 1 : 8192, Merge: true,
                    MergeAhead: random.Next(4) switch { 0 => 1, 1 => 3, _ => 0 }, AheadBytes: random.Next(3) switch { 0 => 1, 1 => 2000, _ => 64 << 20 });
                int rows = Rows(plan, [left, right], options, 1, [0, 1]).Count;
                Assert.True(rows <= AtMost(kind, leftRows, rightRows), $"round {round}: {rows} rows of {leftRows} and {rightRows}, {kind}");
                given += rows;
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
        if (to - from >= 300) Assert.True(given > 10_000, $"only {given} rows were given");
    }

    /// <summary>A table given to be ignored says no order: the join is hashed, and its rows are right whatever order was said.</summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void ATableIgnored_IsNotMergedBy(bool ignoresLeft, bool ignoresRight)
    {
        DeclaredOrder left = ignoresLeft ? DeclaredOrder.Ignore : DeclaredOrder.Check, right = ignoresRight ? DeclaredOrder.Ignore : DeclaredOrder.Check;
        using Made made = new();
        // The one that is ignored is the one out of order.
        IBatchSource[] sources = [made.Of(Pairs(400, left != DeclaredOrder.Ignore), 7, s_byI, left), made.Of(Pairs(300, right != DeclaredOrder.Ignore), 5, s_byI, right)];
        foreach (JoinKind kind in s_kinds) Assert.NotEmpty(Same(Join(Scan(0), Scan(1), ["I"], kind), sources, merged: 0, leansOn: []));
    }

    /// <summary>
    /// A side sorted by the plan itself comes in the plan's order, not the table's: the join is merged by it, leans on nothing the table
    /// says, and does not fail though the table says another order, wrongly, and has it checked.
    /// </summary>
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void ASideSortedByThePlan_LeansOnNoTable(bool sortsLeft, bool sortsRight)
    {
        using Made made = new();
        Random random = new(7);
        (string, SortKey)[] byL = [("L", new SortKey())];
        Row[] Shuffled(int rows) => [.. Enumerable.Range(0, rows).Select(i => R(random.Next(4) == 0 ? null : random.Next(60), rows - i, $"t{i}"))];
        IBatchSource[] sources = [sortsLeft ? made.Of(Shuffled(300), 7, byL) : made.Random(1, 300, 0.2, s_byI), sortsRight ? made.Of(Shuffled(200), 5, byL) : made.Random(2, 200, 0.2, s_byI)];
        LogicalPlan Side(int slot, bool sorts) => sorts ? LogicalPlan.NewSort(Scan(slot), ListModule.OfArray([new SortOrder(Col("I"), false, true)])) : Scan(slot);
        int[] leansOn = [.. ((int[])[0, 1]).Where(slot => !(slot == 0 ? sortsLeft : sortsRight))];
        foreach (JoinKind kind in s_kinds)
        {
            foreach (int threads in (int[])[1, 5])
                Same(Join(Side(0, sortsLeft), Side(1, sortsRight), ["I"], kind), sources, merged: 1, s_small with { Threads = threads }, leansOn: leansOn);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Which joins are merged

    /// <summary>
    /// What decides whether a join is merged: its kind, its keys (columns as they are, or integers cast to a wider integer type, as the
    /// engine casts keys of two types and as SQL writes them: of one type on both sides then, paired as both orders have them, each
    /// once, each under a name no other column of its side has: a name two columns have does not say which of them is in order; a
    /// cast that may change a value, or to no integer, is in no order known), the orders' directions and places of nulls, whether a table says its order at all, and whether a side is a subplan read
    /// twice. A join that is not merged is hashed: its rows are the same either way.
    /// </summary>
    [Theory]
    // Not merged.
    [InlineData("full", 0)]
    [InlineData("cross", 0)]
    [InlineData("a key computed", 0)]
    [InlineData("a key computed under the ordered name", 0)]
    [InlineData("a key cast to a narrower type", 0)]
    [InlineData("a key of floats cast to doubles", 0)]
    [InlineData("keys of decimals cast to another scale", 0)]
    [InlineData("an integer beside a decimal", 0)]
    [InlineData("a decimal beside an integer", 0)]
    [InlineData("a key the order does not start with", 0)]
    [InlineData("keys paired crosswise", 0)]
    [InlineData("a key paired with two", 0)]
    [InlineData("one ascending, one descending", 0)]
    [InlineData("nulls last, nulls first", 0)]
    [InlineData("a table ignored", 0)]
    [InlineData("a subplan on both sides", 0)]
    [InlineData("a subplan on the right side, read again elsewhere", 0)]
    [InlineData("a key's name on two columns of the left", 0)]
    [InlineData("a key's name on two columns of the right", 0)]
    // Merged.
    [InlineData("one key", 1)]
    [InlineData("keys of two types", 1)]
    [InlineData("a short beside an int", 1)]
    [InlineData("an unsigned beside a long", 1)]
    [InlineData("an unsigned beside an int", 1)]
    [InlineData("a key cast as SQL writes it", 1)]
    [InlineData("a key cast twice, under an alias", 1)]
    [InlineData("two keys", 1)]
    [InlineData("the first key of two", 1)]
    [InlineData("a pair written twice", 1)]
    [InlineData("keys under an alias", 1)]
    [InlineData("columns renamed and projected", 1)]
    [InlineData("a table with itself", 1)]
    [InlineData("a subplan read once", 1)]
    [InlineData("both descending, nulls first", 1)]
    public void AJoinIsMerged_WhereBothSidesComeInTheOrderOfItsKeys(string what, int merged)
    {
        using Made made = new();
        MemoryBatchSource ByI(int seed, bool descending = false, bool nullsFirst = false, DeclaredOrder declared = DeclaredOrder.Check) => made.Random(seed, 200, 0.2, [("I", new SortKey(descending, nullsFirst))], declared);
        MemoryBatchSource ByTexts(int seed) => made.Random(seed, 200, 0.2, s_byTexts);
        LogicalPlan Renamed(int slot) => LogicalPlan.NewRename(Scan(slot), ListModule.OfArray(["I"]), ListModule.OfArray(["K"]));
        LogicalPlan Projected(int slot) => LogicalPlan.NewProject(Scan(slot), ListModule.OfArray([Tuple.Create("W", Col("V")), Tuple.Create("K2", Col("I"))]));
        ScalarExpr twice = ScalarExpr.NewCoalesce(ListModule.OfArray([Col("I"), Col("I")]));
        LogicalPlan shared = LogicalPlan.NewShared(7, Scan(0));
        // The rows come by V, which is renamed to T: the side has two columns T, the one in order behind the one that is not.
        MemoryBatchSource By(string column, int seed) => made.Random(seed, 200, 0.2, [(column, new SortKey())]);
        static ScalarExpr Cast(string column, LogicalType type) => ScalarExpr.NewCast(Col(column), type, false);
        LogicalPlan TwoNamedT(int slot) => LogicalPlan.NewRename(Scan(slot), ListModule.OfArray(["V"]), ListModule.OfArray(["T"]));
        (LogicalPlan Plan, IBatchSource[] Sources, int[] LeansOn, bool Ordered) made_ = what switch
        {
            "full" => (Join(Scan(0), Scan(1), ["I"], JoinKind.Full), [ByI(1), ByI(2)], [], false),
            "cross" => (LogicalPlan.NewJoin(Scan(0), Scan(1), ListModule.Empty<ScalarExpr>(), ListModule.Empty<ScalarExpr>(), JoinKind.Cross, Microsoft.FSharp.Core.FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, false, true), [ByI(1), ByI(2)], [], false),
            "a key computed" => (JoinOn(Scan(0), Scan(1), [twice], [Col("I")], JoinKind.Inner), [ByI(1), ByI(2)], [], true),
            "a key computed under the ordered name" => (Join(LogicalPlan.NewWithColumns(Scan(0), ListModule.OfArray([Tuple.Create("I", ScalarExpr.NewUnary(UnaryOp.Negate, Col("I")))])), Scan(1), ["I"], JoinKind.Inner), [ByI(1), ByI(2)], [], true),
            "a key cast to a narrower type" => (JoinOn(Scan(0), Scan(1), [Col("I")], [Cast("L", LogicalTypes.Int32)], JoinKind.Inner), [By("I", 1), By("L", 2)], [], true),
            "a key of floats cast to doubles" => (JoinOn(Scan(0), Scan(1), [Cast("F", LogicalTypes.Float64)], [Col("D")], JoinKind.Inner), [By("F", 1), By("D", 2)], [], true),
            "keys of decimals cast to another scale" => (JoinOn(Scan(0), Scan(1), [Cast("M", LogicalType.NewArrow(new Apache.Arrow.Types.Decimal128Type(38, 6)))], [Cast("M", LogicalType.NewArrow(new Apache.Arrow.Types.Decimal128Type(38, 6)))], JoinKind.Inner), [By("M", 1), By("M", 2)], [], true),
            // The engine's own cast of the integer to the decimal may make a null of a value: no order to merge by.
            "an integer beside a decimal" => (Join(Scan(0), Scan(1), ["I"], JoinKind.Inner, rightKeys: ["M"]), [By("I", 1), By("M", 2)], [], true),
            "a decimal beside an integer" => (Join(Scan(0), Scan(1), ["M"], JoinKind.Inner, rightKeys: ["I"]), [By("M", 1), By("I", 2)], [], true),
            "keys of two types" => (Join(Scan(0), Scan(1), ["I"], JoinKind.Inner, rightKeys: ["L"]), [By("I", 1), By("L", 2)], [0, 1], true),
            "a short beside an int" => (Join(Scan(0), Scan(1), ["S"], JoinKind.Left, rightKeys: ["I"]), [By("S", 1), By("I", 2)], [0, 1], true),
            "an unsigned beside a long" => (Join(Scan(0), Scan(1), ["U"], JoinKind.Inner, rightKeys: ["L"]), [By("U", 1), By("L", 2)], [0, 1], true),
            "an unsigned beside an int" => (Join(Scan(0), Scan(1), ["I"], JoinKind.Inner, rightKeys: ["U"]), [By("I", 1), By("U", 2)], [0, 1], true),
            "a key cast as SQL writes it" => (JoinOn(Scan(0), Scan(1), [Cast("I", LogicalTypes.Int64)], [Col("L")], JoinKind.Inner), [By("I", 1), By("L", 2)], [0, 1], true),
            "a key cast twice, under an alias" => (JoinOn(Scan(0), Scan(1), [ScalarExpr.NewAlias(ScalarExpr.NewCast(Cast("S", LogicalTypes.Int32), LogicalTypes.Int64, true), "k")], [Col("L")], JoinKind.Semi), [By("S", 1), By("L", 2)], [0, 1], true),
            "a key the order does not start with" => (Join(Scan(0), Scan(1), ["V"], JoinKind.Inner), [ByTexts(1), ByTexts(2)], [], true),
            "keys paired crosswise" => (Join(Scan(0), Scan(1), ["T", "V"], JoinKind.Inner, rightKeys: ["V", "T"]), [ByTexts(1), ByTexts(2)], [], true),
            "a key paired with two" => (Join(Scan(0), Scan(1), ["T", "T"], JoinKind.Inner, rightKeys: ["T", "V"]), [ByTexts(1), ByTexts(2)], [], true),
            "one ascending, one descending" => (Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), [ByI(1), ByI(2, descending: true)], [], true),
            "nulls last, nulls first" => (Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), [ByI(1), ByI(2, nullsFirst: true)], [], true),
            "a table ignored" => (Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), [ByI(1), ByI(2, declared: DeclaredOrder.Ignore)], [], true),
            "a subplan on both sides" => (Join(shared, shared, ["I"], JoinKind.Inner), [ByI(1)], [], true),
            // The left side is a table of its own: the subplan on the right alone keeps the join from merging, as the union reads it too.
            "a subplan on the right side, read again elsewhere" => (LogicalPlan.NewUnion(Join(Scan(1), shared, ["I"], JoinKind.Semi), shared, true), [ByI(1), ByI(2)], [], true),
            "a key's name on two columns of the left" => (Project(Join(TwoNamedT(0), Scan(1), ["T"], JoinKind.Inner), ("I", Col("I")), ("L", Col("L")), ("T_r", Col("T_r")), ("V", Col("V"))), [By("V", 1), By("T", 2)], [], true),
            "a key's name on two columns of the right" => (Project(Join(Scan(0), TwoNamedT(1), ["T"], JoinKind.Semi), ("I", Col("I")), ("L", Col("L")), ("T", Col("T")), ("V", Col("V"))), [By("T", 1), By("V", 2)], [], true),
            "one key" => (Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), [ByI(1), ByI(2)], [0, 1], true),
            "two keys" => (Join(Scan(0), Scan(1), ["T", "V"], JoinKind.Inner), [ByTexts(1), ByTexts(2)], [0, 1], true),
            "the first key of two" => (Join(Scan(0), Scan(1), ["T"], JoinKind.Inner), [ByTexts(1), ByTexts(2)], [0, 1], true),
            "a pair written twice" => (Join(Scan(0), Scan(1), ["I", "I"], JoinKind.Inner), [ByI(1), ByI(2)], [0, 1], true),
            "keys under an alias" => (JoinOn(Scan(0), Scan(1), [ScalarExpr.NewAlias(Col("I"), "k")], [ScalarExpr.NewAlias(Col("I"), "k")], JoinKind.Inner), [ByI(1), ByI(2)], [0, 1], true),
            "columns renamed and projected" => (Join(Renamed(0), Projected(1), ["K"], JoinKind.Inner, rightKeys: ["K2"]), [ByI(1), ByI(2)], [0, 1], true),
            "a table with itself" => (Join(Scan(0), Scan(0), ["I"], JoinKind.Inner), [ByI(1)], [0], true),
            "a subplan read once" => (Join(shared, Scan(1), ["I"], JoinKind.Inner), [ByI(1), ByI(2)], [0, 1], true),
            "both descending, nulls first" => (Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), [ByI(1, true, true), ByI(2, true, true)], [0, 1], true),
            _ => throw new ArgumentException(what),
        };
        Assert.NotEmpty(Same(made_.Plan, made_.Sources, merged, ordered: made_.Ordered, leansOn: made_.LeansOn));
    }

    /// <summary>
    /// A join that would give two columns of one name is refused whichever way it is done: asked to merge, the engine says so once, in
    /// the words it has for the hashed join, and merges nothing.
    /// </summary>
    [Fact]
    public void AJoinOfTwoColumnsOfOneName_IsRefusedOnce_MergedOrHashed()
    {
        using Made made = new();
        IBatchSource[] sources = [made.Random(1, 200, 0.2, s_byI), made.Random(2, 200, 0.2, s_byI)];
        // The left has T and T_r, the right's T is to be T_r too.
        LogicalPlan left = LogicalPlan.NewRename(Scan(0), ListModule.OfArray(["V"]), ListModule.OfArray(["T_r"]));
        foreach (JoinKind kind in (JoinKind[])[JoinKind.Inner, JoinKind.Left])
        {
            IReadOnlyList<string> Parts(bool merge) =>
                Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(Join(left, Scan(1), ["I"], kind), [.. sources.Select(SourceBinding.NewTable)], s_small with { Merge = merge })).Parts;
            Assert.Equal(["Join: two columns named 'T_r'"], Parts(true));
            Assert.Equal(Parts(false), Parts(true));
        }
        // The same sides merge where the join gives none of the right's columns.
        Assert.NotEmpty(Same(Join(left, Scan(1), ["I"], JoinKind.Semi), sources, merged: 1, leansOn: [0, 1]));
    }

    /// <summary>Merging is the engine's to choose: left to it, or asked for, every join that can be is merged and the tables' orders leaned on; refused, every join is hashed and no order leaned on.</summary>
    [Theory]
    [InlineData(null, 1)]
    [InlineData(true, 1)]
    [InlineData(false, 0)]
    public void EveryJoinThatCanBeIsMerged_UnlessRefused(bool? merge, int merged)
    {
        using Made made = new();
        IBatchSource[] sources = [made.Random(1, 200, 0.2, s_byI), made.Random(2, 200, 0.2, s_byI)];
        foreach (JoinKind kind in s_kinds) Rows(Join(Scan(0), Scan(1), ["I"], kind), sources, s_small with { Merge = merge }, merged, merged == 0 ? [] : [0, 1]);
    }
}
