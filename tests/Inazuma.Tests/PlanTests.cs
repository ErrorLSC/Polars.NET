using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Ordering;
using Kaminari.Samidare.IR.Passes;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Seseragi.Files.Tests;
using Polars.TestSupport;

using static Inazuma.Tests.WindowTests;

namespace Inazuma.Tests;

/// <summary>Whole plans on the engine against the IR evaluated row by row (<see cref="IrEvaluator"/>).</summary>
[RunsLong]
public sealed partial class PlanTests
{
    internal static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    internal static ScalarExpr Lit(LiteralValue value) => ScalarExpr.NewLiteral(value);

    internal static ScalarExpr Int(int value) => Lit(LiteralValue.NewInt32(value));

    internal static ScalarExpr Bin(BinaryOp op, ScalarExpr l, ScalarExpr r) => ScalarExpr.NewBinary(op, l, r);

    internal static LogicalPlan Scan(LogicalSchema? schema = null) => LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), schema ?? Tables.Schema);

    internal static LogicalPlan Project(LogicalPlan input, params (string, ScalarExpr)[] columns) =>
        LogicalPlan.NewProject(input, ListModule.OfSeq(columns.Select(static c => Tuple.Create(c.Item1, c.Item2))));

    internal static LogicalPlan WithColumns(LogicalPlan input, params (string, ScalarExpr)[] columns) =>
        LogicalPlan.NewWithColumns(input, ListModule.OfSeq(columns.Select(static c => Tuple.Create(c.Item1, c.Item2))));

    /// <summary>A table of <see cref="Row"/>s without any.</summary>
    internal static readonly MemoryBatchSource NoRows = new("rows", new Schema([.. Tables.Schema.Fields.Select(static f => new Field(f.Name, ((LogicalType.Arrow)f.DataType).arrowType, true))], null), []);

    internal static T WithRows<T>(Random random, Row[] rows, Func<IBatchSource, T> run, IReadOnlyList<(string Column, SortKey Order)>? order = null, DeclaredOrder declaredOrder = DeclaredOrder.Check)
    {
        List<RecordBatch> batches = Tables.Batches(random, rows);
        try
        {
            return run(new MemoryBatchSource("rows", batches[0].Schema, batches, order, declaredOrder));
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // The model: a plan applied to rows of values

    internal sealed record Model(List<(string Name, LogicalType Type)> Columns, List<object?[]> Rows)
    {
        /// <summary>Whether the rows have an order: not after groups that may come in any.</summary>
        public bool InOrder { get; init; } = true;

        public Func<string, object?> At(object?[] row) => name => row[IndexOf(name)];

        // (Not FindIndex: asked for each column of each row, a closure each time.)
        private int IndexOf(string name)
        {
            for (int c = 0; c < Columns.Count; c++)
            {
                if (Columns[c].Name == name) return c;
            }
            return -1;
        }
    }

    internal static Model Start(Row[] rows) => new(
        [.. Tables.Schema.Fields.Select(static f => (f.Name, f.DataType))],
        [.. rows.Select(static r => (object?[])[r.I, r.L, r.S, r.U, r.F, r.D, r.T, r.V, r.B, r.Day, r.At, r.M])]);

    /// <summary>A random operator on top of <paramref name="plan"/>, and what it makes of the model.</summary>
    internal static (LogicalPlan, Model) Grow(Random random, LogicalPlan plan, Model model)
    {
        RandomExpressions expressions = new(random);
        int depth = random.Next(1, 4);
        // Which rows a limit keeps, and how they are numbered, depends on their order.
        switch (random.Next(model.InOrder ? 19 : 16))
        {
            case 0 or 1:
            {
                ScalarExpr predicate = expressions.Of(LogicalTypes.Boolean, model.Columns, depth);
                return (LogicalPlan.NewFilter(plan, predicate), model with { Rows = [.. model.Rows.Where(r => IrEvaluator.Eval(predicate, model.At(r)) is true)] });
            }
            case 2:
            {
                (string Name, ScalarExpr Value)[] columns = [.. Enumerable.Range(0, random.Next(1, 6)).Select(i => ($"p{i}", expressions.Of(model.Columns, depth)))];
                Model projected = new([.. columns.Select(c => (c.Name, IrOps.InferType(SchemaOf(model), c.Value)))],
                    [.. model.Rows.Select(r => (object?[])[.. columns.Select(c => IrEvaluator.Eval(c.Value, model.At(r)))])]) { InOrder = model.InOrder };
                return (Project(plan, columns), projected);
            }
            case 3:
            {
                // One column replaced (read by the other too), one added.
                string replaced = model.Columns[random.Next(model.Columns.Count)].Name, added = "w" + model.Columns.Count;
                (string Name, ScalarExpr Value)[] columns = [(replaced, expressions.Of(model.Columns, depth)), (added, expressions.Of(model.Columns, depth))];
                int at = model.Columns.FindIndex(c => c.Name == replaced);
                List<(string, LogicalType)> types = [.. model.Columns, (added, IrOps.InferType(SchemaOf(model), columns[1].Value))];
                types[at] = (replaced, IrOps.InferType(SchemaOf(model), columns[0].Value));
                return (WithColumns(plan, columns), new(types, [.. model.Rows.Select(r =>
                {
                    object?[] row = [.. r, IrEvaluator.Eval(columns[1].Value, model.At(r))];
                    row[at] = IrEvaluator.Eval(columns[0].Value, model.At(r));
                    return row;
                })]) { InOrder = model.InOrder });
            }
            case 4 or 5:
                return Aggregated(random, plan, model, expressions, depth);
            case 6:
                return Sorted(random, plan, model, expressions, depth);
            case 7:
                return United(random, plan, model, expressions, depth);
            case 8:
                return Distinct(random, plan, model);
            case 9 or 10 or 11:
                return Joined(random, plan, model, expressions);
            case 12 or 13:
                return WithWindows(random, plan, model, expressions, depth);
            case 14:
                return Leading(random, plan, model, expressions, depth);
            case 15:
                return Leveled(random, plan, model, expressions, depth);
            case 16:
                return Numbered(random, plan, model);
            default:
            {
                int offset = random.Next(3) == 0 ? 0 : random.Next(200), count = random.Next(5) == 0 ? 0 : random.Next(900);
                if (random.Next(4) == 0)
                {
                    // Counted from the end: of fewer rows, those before the first are counted and not there.
                    int first = model.Rows.Count - ++offset;
                    // (Or turned round, or without the last ones.)
                    if (count % 3 == 0) return (LogicalPlan.NewReverse(plan), model with { Rows = [.. Enumerable.Reverse(model.Rows)] });
                    if (count % 3 == 1) return (LogicalPlan.NewSkipLast(plan, (uint)offset), model with { Rows = [.. model.Rows.SkipLast(offset)] });
                    return (LogicalPlan.NewLimit(plan, -offset, (uint)count), model with { Rows = [.. model.Rows.Skip(first).Take(count + Math.Min(first, 0))] });
                }
                return (LogicalPlan.NewLimit(plan, offset, (uint)count), model with { Rows = [.. model.Rows.Skip(offset).Take(count)] });
            }
        }
    }

    internal static LogicalSchema SchemaOf(Model model) => LogicalSchema.OfFields(model.Columns.Select(static c => Tuple.Create(c.Name, c.Type)));

    /// <summary>The first value that differs, or null.</summary>
    internal static string? Difference(Model model, List<object?[]> actual)
    {
        List<object?[]> expected = model.Rows;
        if (expected.Count != actual.Count) return $"{actual.Count} rows, not {expected.Count}";
        if (!model.InOrder)
        {
            Dictionary<object?[], int> left = expected.GroupBy(static r => r, new Keys()).ToDictionary(static g => g.Key, static g => g.Count(), new Keys());
            return actual.Find(r => !left.TryGetValue(r, out int count) || (left[r] = count - 1) < 0) is { } other ? $"no such row, or fewer: {string.Join(", ", other.Select(static v => v ?? "null"))}" : null;
        }
        for (int i = 0; i < expected.Count; i++)
        {
            for (int c = 0; c < expected[i].Length; c++)
            {
                if (!Equals(expected[i][c], actual[i][c])) return $"row {i}, column {c}: {actual[i][c] ?? "null"}, not {expected[i][c] ?? "null"}";
            }
        }
        return null;
    }

    [Fact]
    public void RandomPlans_GiveWhatTheModelGives()
    {
        List<string> wrong = [];
        long compared = 0, handed = 0, leftOut = 0, filtered = 0, besideFilters = 0, takenOut = 0, inOrderReads = 0, refused = 0, believed = 0, trustedWrongly = 0, merged = 0, grouped = 0, hashed = 0;
        SpillWatch spills = new();
        int[] lengths = [0, 1, 63, 64, 65, 127, 128, 129, 1000, 2500];
        // INAZUMA_ROUNDS=from-to runs other rounds than the first thousand: a step's 20000 as shards side by side (the /step skill).
        int[] rounds = [.. (Environment.GetEnvironmentVariable("INAZUMA_ROUNDS") ?? "0-1000").Split('-').Select(int.Parse)];
        for (int round = rounds[0]; round < rounds[1]; round++)
        {
            Random random = new(94000000 + round);
            Row[] rows = [.. Enumerable.Range(0, lengths[random.Next(lengths.Length)]).Select(_ => Tables.Random(random, random.Next(3) * 0.3))];
            // In a third of the rounds the source says the order of its rows (by draws of their own: the plans of a round stay what they
            // were), and in a quarter of those it lies. Sorts by what it says come into the plan, right over the scan and further up.
            Random orders = new(77000000 + round);
            string[] names = [.. Tables.Schema.Fields.Select(static f => f.Name)];
            (string Column, SortKey Order)[] said = orders.Next(3) != 0 ? [] : [.. names.OrderBy(_ => orders.Next()).Take(orders.Next(1, 3)).Select(n => (n, new SortKey(orders.Next(2) == 0, orders.Next(2) == 0)))];
            (ScalarExpr, bool, bool)[] saidKeys = [.. said.Select(static k => (Col(k.Column), k.Order.Descending, !k.Order.NullsFirst))];
            int[] saidPlaces = [.. said.Select(k => System.Array.IndexOf(names, k.Column))];
            // (Of each row once, not at each comparison.)
            Dictionary<Row, object?[]> saidOf = new(ReferenceEqualityComparer.Instance);
            object?[] Said(Row row) => saidOf.TryGetValue(row, out object?[]? of) ? of : saidOf[row] = Start([row]).Rows[0] is var whole ? [.. saidPlaces.Select(p => whole[p])] : [];
            Comparer<Row> bySaid = Comparer<Row>.Create((x, y) => Order(Said(x), Said(y), saidKeys));
            if (said.Length > 0 && orders.Next(4) != 0) rows = [.. rows.Order(bySaid)];
            // A source checks what it says, or (a third of those that say something) is trusted: then nothing fails, whatever the rows.
            DeclaredOrder way = said.Length > 0 && orders.Next(3) == 0 ? DeclaredOrder.Trust : DeclaredOrder.Check;
            bool holds = rows.Zip(rows.Skip(1)).All(pair => bySaid.Compare(pair.First, pair.Second) <= 0);
            s_start = Start(rows);
            var (plan, model) = (Scan(), s_start);
            (LogicalPlan, Model) SortedAsSaid(LogicalPlan plan, Model model)
            {
                // By the first keys said, as said, or with the last of them turned: that one sorts.
                var keys = saidKeys[..orders.Next(1, said.Length + 1)];
                if (orders.Next(5) == 0) keys[^1] = orders.Next(2) == 0 ? (keys[^1].Item1, !keys[^1].Item2, keys[^1].Item3) : (keys[^1].Item1, keys[^1].Item2, !keys[^1].Item3);
                return said.Take(keys.Length).All(k => model.Columns.Exists(c => c.Name == k.Column)) ? SortedBy(plan, model, keys) : (plan, model);
            }
            if (said.Length > 0 && orders.Next(2) == 0) (plan, model) = SortedAsSaid(plan, model);
            // Over a table that says an order, in half the rounds (by draws of their own again): a join with the table itself by the first
            // columns it says, or its groups by them, which the engine merges and makes as the rows come where that is left to it. (No
            // groups by floating keys: which zero a key is given as is open, and what is computed of it next would tell.)
            Random ways = new(55000000 + round);
            if (said.Length > 0 && ways.Next(2) == 0)
            {
                string[] by = [.. said.Take(ways.Next(1, said.Length + 1)).Select(static k => k.Column)];
                bool floats = by.Any(name => model.Columns.Find(c => c.Name == name).Type is var type && (type.Equals(LogicalTypes.Float32) || type.Equals(LogicalTypes.Float64)));
                if (ways.Next(2) == 0) (plan, model) = Joined(ways, plan, model, new(ways), by);
                else if (!floats) (plan, model) = Aggregated(ways, plan, model, new(ways), 2, [.. by.OrderBy(_ => ways.Next()).Select(static name => (name, (ScalarExpr)Col(name)))]);
            }
            for (int step = random.Next(1, 5); step > 0; step--)
            {
                (plan, model) = Grow(random, plan, model);
                if (said.Length > 0 && orders.Next(3) == 0) (plan, model) = SortedAsSaid(plan, model);
            }
            EngineOptions options = new(random.Next(3) switch { 0 => 64, 1 => 128, _ => 4096 }, random.Next(3) * 0.5, random.Next(4) switch { 0 => 0, 1 => 0.5, 2 => 1, _ => null }, random.Next(2) == 0 ? 1 : 65536);
            options = options with { Threads = random.Next(4) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows = options.BlockRows << random.Next(3), RowsApart = random.Next(3) switch { 0 => 0, 1 => 7, _ => 65536 }, MostApart = random.Next(3) switch { 0 => 0, 1 => 100, _ => 1 << 21 }, Build = random.Next(3) switch { 0 => JoinSide.Left, 1 => JoinSide.Right, _ => null } };
            // Rows that are the source's as they come are handed on by pieces from one row on, in half the rounds (no draw: the plans stay what they were).
            if (round % 2 == 0) options = options with { PassRows = 1 };
            // Joins and groupings are the engine's to do in half the rounds each (merged, made as the rows come, a sort left out for them:
            // where a table says an order), and hashed in the others (no draw).
            options = options with { Merge = round / 2 % 2 == 0 ? null : false, Group = round / 4 % 2 == 0 ? null : false };
            // In a third of the rounds what a sort, a grouping or a join holds is written to files once it is of so many bytes, few or some more (no draw); INAZUMA_SPILL=1: in all of them.
            if (round % 3 == 2 || Environment.GetEnvironmentVariable("INAZUMA_SPILL") is "1") options = options with { SpillFrom = (round / 3 % 3) switch { 0 => 1, 1 => 3000, _ => 30_000 }, Spills = spills };
            bool leans = false;
            string What() => $"round {round}, {options}{(said.Length > 0 ? $", the source says {string.Join(", ", said)}{(holds ? "" : ", which is wrong")}{(way == DeclaredOrder.Trust ? ", trusted" : "")}" : "")}\n{IrOps.Format(plan)}";
            List<object?[]> actual;
            FSharpList<int> leaned = FSharpList<int>.Empty;
            int opened = 0;
            try
            {
                // The source applies what joins tell it of the rows they keep (as a file's reader does): all of it, some or none. In a third
                // of the rounds it takes filters too, the plan's and the keys joins ask for, beside which it is handed the joins' tests.
                actual = WithRows(random, rows, source =>
                {
                    Tested tested = new(source, new Random(round), filters: round % 3 == 1);
                    // The optimizer's last pass, with what the source says: the Sorts it takes out by that, and the source then read with its order checked.
                    SourceBinding[] sources = [SourceBinding.NewTable(tested)];
                    (LogicalPlan without, leaned) = KnownOrder.dropRedundantSortsLeaning(true, FuncConvert.FromFunc<LogicalPlanSource, FSharpList<ColumnOrder>>(slot => KnownOrder.saidBy(sources, slot)), plan);
                    try
                    {
                        CompiledQuery query = CompiledQuery.Create(without, sources, options with { KeyTestRows = round % 4 == 0 ? EngineOptions.Default.KeyTestRows : 0, KeyRows = round % 4 == 0 ? EngineOptions.Default.KeyRows : 0 }, [.. leaned]);
                        // What the engine leans on of itself is read as what the optimizer left a Sort out for is.
                        leans = query.LeansOn.Count > 0;
                        (merged, grouped) = (merged + query.Merged, grouped + query.Grouped);
                        if (said.Length > 0 && query.Merged + query.Grouped == 0) hashed++;
                        List<object?[]> given = Tables.Run(query, without);
                        (handed, leftOut, filtered) = (handed + tested.Handed.Count, leftOut + tested.LeftOut, filtered + tested.Filtered);
                        if (tested.Filtered > 0) besideFilters += tested.Handed.Count;
                        return given;
                    }
                    finally
                    {
                        opened = tested.Opened;
                        Assert.Equal(leans ? tested.Opened : 0, tested.OpenedInOrder);
                    }
                }, said, way);
            }
            // A plan that leans on an order the rows do not come in fails by the first read of them, naming the row.
            catch (InvalidDataException e) when (leans && !holds && way == DeclaredOrder.Check && e.Message.Contains("of 'rows' sorts before the row above it by '"))
            {
                refused++;
                continue;
            }
            catch (Exception e)
            {
                wrong.Add($"{e}\n{What()}");
                continue;
            }
            if (leans)
            {
                if (!leaned.IsEmpty) takenOut++;
                inOrderReads += opened;
                if (!holds && way == DeclaredOrder.Trust)
                {
                    // Rows of a plan that sorted nothing, merged what was in no order or took rows apart for groups: not the model's, and no one's to tell.
                    trustedWrongly++;
                    continue;
                }
                if (!holds && opened > 0)
                {
                    wrong.Add($"the source was read for a plan that leans on its order, and nothing failed\n{What()}");
                    continue;
                }
            }
            else if (!holds) believed++;
            compared += actual.Count;
            if (Difference(model, actual) is { } difference) wrong.Add($"{difference}\n{What()}");
        }
        if (wrong.Count > 0) Assert.Fail($"{wrong.Count} plans went wrong:\n{string.Join("\n\n", wrong.OrderBy(static w => w.Length).Take(5))}");
        Assert.True(compared > 50_000, $"only {compared} rows were compared");
        Assert.True(handed > 20 && leftOut > 1000, $"sources were handed {handed} tests of rows and left {leftOut} rows out");
        Assert.True(filtered > 20 && besideFilters > 2, $"sources took {filtered} filters, and were handed {besideFilters} tests of rows in the runs with one");
        Assert.True(takenOut > 50 && inOrderReads > 50 && refused > 10 && believed > 10 && trustedWrongly > 3,
            $"{takenOut} plans ran without a Sort by what their source says ({inOrderReads} reads with the order checked), {refused} were refused for a wrong order, {believed} wrong orders did not matter, {trustedWrongly} were trusted");
        Assert.True(merged > 10 && grouped > 10 && hashed > 50, $"{merged} joins were merged and {grouped} groupings done as their rows came; {hashed} plans over a table that says an order had neither");
        Assert.True(spills.Sorted > 100 && spills.Grouped > 100 && spills.Joined > 100 && spills.Kept > 100 && spills.Walked > 100 && spills.Resident > 3, $"{spills.Sorted} runs of sorts, {spills.Grouped} of groupings, {spills.Joined} of joins and windows and {spills.Kept} of rows kept were written, {spills.Walked} windows gone through in their order, {spills.Resident} joins had partitions in memory");
    }

    [Fact]
    public void ALimitStopsReading()
    {
        Row[] rows = [.. Enumerable.Range(0, 100).Select(static i => new Row(i, null, null, null, null, null, null, null, null, null, null, null))];
        WithRows(new Random(1), rows, source =>
        {
            Counting counting = new(source, times: 50);
            LogicalPlan plan = Project(LogicalPlan.NewLimit(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(10))), 5, 3), ("I", Col("I")));
            Assert.Equal([15, 16, 17], Tables.Run(plan, counting).Select(static r => r[0]));
            Assert.True(counting.Read <= 2, $"{counting.Read} batches were read");
            Assert.Equal([0], counting.Columns!); // the one column the plan needs
            Assert.Equal(1, counting.Closed);
            // No rows asked for: the source is not opened.
            Counting unread = new(source, times: 1);
            Assert.Empty(Tables.Run(LogicalPlan.NewLimit(Scan(), 0, 0), unread));
            Assert.Null(unread.Columns);
            return 0;
        });
    }

    /// <summary>A source whose batches come over again <paramref name="times"/> times, counting what is asked of it.</summary>
    internal sealed class Counting(IBatchSource source, int times) : IBatchSource
    {
        public int Read, Closed, Asked;

        /// <summary>The read that fails, once (the reads after it would give rows).</summary>
        public int FailsAt { get; init; }

        /// <summary>The read in which <see cref="Cancelled"/> is cancelled.</summary>
        public int CancelsAt { get; init; }

        public CancellationTokenSource? Cancelled { get; init; }

        public IReadOnlyList<int>? Columns;
        public string Name => source.Name;
        public LogicalSchema Schema => source.Schema;

        public IBatchStream Open(IReadOnlyList<int> columns)
        {
            Columns = columns;
            return new Stream(this, source, columns, times);
        }

        private sealed class Stream(Counting counting, IBatchSource source, IReadOnlyList<int> columns, int times) : IBatchStream
        {
            private IBatchStream _inner = source.Open(columns);
            private int _left = times;

            public Schema Schema => _inner.Schema;

            public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
            {
                await Task.Yield();
                return ReadNextRecordBatch(cancellationToken);
            }

            public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
            {
                if (++counting.Asked == counting.FailsAt) throw new IOException("the third read");
                if (counting.Asked == counting.CancelsAt) counting.Cancelled!.Cancel();
                cancellationToken.ThrowIfCancellationRequested();
                RecordBatch? batch = _inner.ReadNextRecordBatch(cancellationToken);
                while (batch is null && --_left > 0) batch = (_inner = source.Open(columns)).ReadNextRecordBatch(cancellationToken);
                if (batch is not null) counting.Read++;
                return batch;
            }

            public void Dispose() => counting.Closed++;
        }
    }

    [Fact]
    public void AnExpressionComputedTwice_IsComputedOnce_AndNoOneReadsWhatIsNotAsked()
    {
        ScalarExpr sum = Bin(BinaryOp.Add, Col("I"), Int(1)), twice = ScalarExpr.NewConditional(Bin(BinaryOp.Gt, Col("I"), Int(2)), sum, sum);
        LogicalPlan plan = Project(WithColumns(Scan(), ("unread", Bin(BinaryOp.Multiply, Col("L"), Col("L"))), ("x", sum)), ("x", Col("x")), ("y", twice), ("z", sum));
        Pipeline pipeline = Kaminari.Inazuma.Binding.PlanBinder.Bind(plan, [SourceBinding.NewTable(NoRows)]).Stages.Single().Pipelines.Single();
        Assert.Equal(["I"], pipeline.Columns.Select(static c => c.Name));
        Assert.Equal(2, pipeline.Steps.Length); // the sum and the conditional
    }

    /// <summary>Rows are left out before the next filter when that one is dear and few columns are carried.</summary>
    [Fact]
    public void AFilter_CompactsForWhatComesNext()
    {
        ScalarExpr first = Bin(BinaryOp.Lt, Col("I"), Int(5)), cheap = Bin(BinaryOp.Lt, Col("I"), Int(3));
        ScalarExpr search = ScalarExpr.NewFunction(ScalarFunction.StrContains, ListModule.OfArray([Col("T"), Lit(LiteralValue.NewString("a")), Lit(LiteralValue.NewBool(true))]), LogicalTypes.Boolean);
        LogicalPlan Filters(params ScalarExpr[] predicates) => predicates.Aggregate(Scan(), LogicalPlan.NewFilter);
        (string, ScalarExpr)[] one = [("I", Col("I"))];

        Assert.Equal([NextUse.Filter, NextUse.Result], Steps(Project(Filters(first, cheap), one)).Select(static s => s.Next));
        Assert.True(Share(Steps(Project(Filters(first, cheap), one))) < 0.2);
        double narrow = Share(Steps(Project(Filters(first, search), one))), wide = Share(Steps(Filters(first, search)));
        Assert.InRange(narrow, 0.6, 1);
        Assert.InRange(wide, 0.1, narrow - 0.2);
        // The entries of a dictionary are searched once: its rows are cheap.
        Assert.True(Share(Steps(Project(Filters(first, search), one)), BlockEncoding.Dictionary) < 0.15);
        // Every filter up to the next value computed counts; the ones behind it do not.
        Assert.True(Share(Steps(Project(Filters(first, cheap, search), one))) > narrow);
        SelectingStep[] steps = Steps(LogicalPlan.NewFilter(WithColumns(Filters(first, cheap), ("x", Bin(BinaryOp.Add, Col("L"), Col("L")))), search));
        Assert.Equal([NextUse.Filter, NextUse.Values, NextUse.Result], steps.Select(static s => s.Next));
        Assert.True(Share(steps) < 0);
        // A limit in between looks at no value.
        steps = Steps(Project(LogicalPlan.NewLimit(Filters(first), 0, 7), ("x", Bin(BinaryOp.Add, Col("L"), Col("L")))));
        Assert.Equal([NextUse.Values, NextUse.Values], steps.Select(static s => s.Next));

        // The share the first filter goes by, all columns coming in one encoding.
        static double Share(SelectingStep[] steps, BlockEncoding encoding = BlockEncoding.Flat) =>
            steps[0].CompactBeforeFilter([.. Enumerable.Repeat(new ColumnBlock { Encoding = encoding }, 100)]);

        static SelectingStep[] Steps(LogicalPlan plan) =>
            [.. Kaminari.Inazuma.Binding.PlanBinder.Bind(plan, [SourceBinding.NewTable(NoRows)]).Stages.Single().Pipelines.Single().Steps.OfType<SelectingStep>()];
    }

    [Fact]
    public void Everything_NotSupported_IsNamed()
    {
        ScalarExpr upper = ScalarExpr.NewFunction(ScalarFunction.NewCustom("no_such_function"), ListModule.OfArray([Col("T")]), LogicalTypes.String);
        ScalarExpr middle = ScalarExpr.NewAggregation(AggKind.NewQuantile(0.5, QuantileMethod.Nearest), Col("L"), false);
        LogicalPlan plan = LogicalPlan.NewExplode(
            WithColumns(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Eq, upper, Lit(LiteralValue.NewString("A")))),
                ("middle", middle), ("ok", Col("I")), ("mixed", Bin(BinaryOp.Add, Col("I"), Col("L"))), ("none", Col("nothing"))),
            ListModule.OfArray(["I", "L"]), false, false);
        var refused = Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(plan, [SourceBinding.NewTable(NoRows)]));
        Assert.Equal(5, refused.Parts.Count);
        Assert.Contains("no_such_function", refused.Parts[0]);
        Assert.StartsWith("Filter: ", refused.Parts[0]);
        Assert.Contains("col(\"T\")", refused.Parts[0]);
        Assert.StartsWith("WithColumns: Quantile", refused.Parts[1]);
        Assert.Contains("(over Int32, Int64)", refused.Parts[2]);
        Assert.Contains("there is no column 'nothing'", refused.Parts[3]);
        Assert.Equal("Explode: of 2 columns at once", refused.Parts[4]);
        Assert.Contains("- Explode", refused.Message);
    }

    [Fact]
    public void AFunctionOfWhatItDoesNotTake_IsNamed()
    {
        static ScalarExpr Typed(ScalarFunction f, LogicalType type, params ScalarExpr[] args) => ScalarExpr.NewFunction(f, ListModule.OfArray(args), type);
        static ScalarExpr Text(string value) => Lit(LiteralValue.NewString(value));
        ScalarFunction round = ScalarFunction.NewRound(RoundMode.HalfToEven);
        ScalarExpr day = Lit(LiteralValue.NewTimeSpan(TimeSpan.FromHours(30)));
        foreach (ScalarExpr refused in (ScalarExpr[])
        [
            Typed(round, LogicalType.Unknown, Col("D"), Int(-1)), Typed(round, LogicalType.Unknown, Col("D"), Int(16)), Typed(round, LogicalType.Unknown, Col("F"), Int(7)), Typed(round, LogicalType.Unknown, Col("D"), Col("I")),
            Typed(ScalarFunction.ConcatString, LogicalTypes.String, Text(","), Col("T"), Col("I")), Typed(ScalarFunction.ConcatString, LogicalTypes.String, Col("V"), Col("T")),
            Typed(ScalarFunction.FormatString, LogicalTypes.String, Text("{{}}{}"), Col("T")), Typed(ScalarFunction.FormatString, LogicalTypes.String, Text("{}"), Col("I")),
            Typed(ScalarFunction.DtOffsetBy, LogicalTypes.Date, Col("Day"), day), Agg(AggKind.NewVar(0), Col("M")),
        ])
            Assert.Single(Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(Project(Scan(), ("x", refused)), [SourceBinding.NewTable(NoRows)])).Parts);
    }

    /// <summary>Literals alone, in every function: worked out when the plan is bound or for one row, not refused.</summary>
    [Fact]
    public void FunctionsOfLiterals()
    {
        static ScalarExpr Typed(ScalarFunction f, LogicalType type, params ScalarExpr[] args) => ScalarExpr.NewFunction(f, ListModule.OfArray(args), type);
        static ScalarExpr Text(string value) => Lit(LiteralValue.NewString(value));
        ScalarExpr none = Lit(LiteralValue.NewNull(LogicalTypes.String));
        static ScalarExpr Day(int day) => Lit(LiteralValue.NewDate(new DateOnly(2000, 2, day)));
        static ScalarExpr Moved(ScalarExpr from, int days) => Typed(ScalarFunction.DtOffsetBy, LogicalTypes.Date, from, Lit(LiteralValue.NewTimeSpan(TimeSpan.FromDays(days))));
        Row[] rows = [.. Enumerable.Range(0, 100).Select(static i => Tables.Random(new Random(i), 0) with { I = i, Day = new DateOnly(2000, 1, 1).AddDays(i) })];
        LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Gt, Moved(Col("Day"), 5), Moved(Day(29), 1))),
            ("I", Col("I")), ("upper", Typed(ScalarFunction.ToUpper, LogicalTypes.String, Text("a longer value"))), ("none", Typed(ScalarFunction.ToLower, LogicalTypes.String, none)),
            ("joined", Typed(ScalarFunction.ConcatString, LogicalTypes.String, Text("-"), Text("a"), none, Text("b"))), ("empty", Typed(ScalarFunction.ConcatString, LogicalTypes.String, Text("-"))),
            ("moved", Moved(Day(28), 2)), ("rounded", Fn(ScalarFunction.NewRound(RoundMode.HalfAwayFromZero), Lit(LiteralValue.NewFloat64(2.5)))));
        List<object?[]> actual = WithRows(new Random(1), rows, source => Tables.Run(plan, source));
        // January has 31 days, February 29: day 60 is March 1.
        Assert.Equal(Enumerable.Range(56, 44).Select(static i => (object?[])[i, "A LONGER VALUE", null, "a--b", "", new DateOnly(2000, 3, 1), 3.0]), actual);
    }

    [Fact]
    public void AColumnOfATypeNotHeld_IsRefusedOnlyWhereItIsRead()
    {
        Schema schema = new([new Field("a", Int32Type.Default, true), new Field("list", new ListType(new Decimal256Type(50, 0)), true)], null);
        MemoryBatchSource source = new("nested", schema, []);
        Assert.Empty(Tables.Run(Project(Scan(source.Schema), ("a", Col("a"))), source));
        string whole = Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(Scan(source.Schema), [SourceBinding.NewTable(source)])).Message;
        Assert.Contains("column 'list' of type ", whole);
        LogicalPlan read = Project(Scan(source.Schema), ("n", ScalarExpr.NewUnary(UnaryOp.IsNull, Col("list"))));
        // A column the source does not have.
        LogicalPlan missing = Scan(LogicalSchema.OfFields([Tuple.Create("b", LogicalTypes.Int32)]));
        Assert.Contains("the source 'nested' has no column 'b'", Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(missing, [SourceBinding.NewTable(source)])).Message);
        Assert.Contains("column 'list'", Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(read, [SourceBinding.NewTable(source)])).Message);
    }

    [Fact]
    public void AnEmptyPlan_AndAPlanWithoutColumns()
    {
        Assert.Empty(Tables.Run(WithColumns(LogicalPlan.NewEmpty(Tables.Schema), ("x", Bin(BinaryOp.Add, Col("I"), Int(1)))), new MemoryBatchSource("none", new Schema([], null), [])));
        Row[] rows = [.. Enumerable.Range(0, 130).Select(static i => new Row(i, null, null, null, null, null, null, null, null, null, null, null))];
        // No column is read, one literal comes on every row.
        List<object?[]> ones = WithRows(new Random(2), rows, source => Tables.Run(Project(Scan(), ("one", Int(1)), ("text", Lit(LiteralValue.NewString("longer than twelve")))), source));
        Assert.Equal(130, ones.Count);
        Assert.All(ones, static r => Assert.Equal([1, "longer than twelve"], r));
    }

    /// <summary>Every type a block holds, through a filter, a null replaced and a conditional, into the result.</summary>
    [Fact]
    public async Task EveryTypeHeld_GoesThrough()
    {
        IArrowType[] types =
        [
            NullType.Default, BooleanType.Default, Int8Type.Default, UInt8Type.Default, Int16Type.Default, UInt16Type.Default, Int32Type.Default, UInt32Type.Default,
            Int64Type.Default, UInt64Type.Default, HalfFloatType.Default, FloatType.Default, DoubleType.Default, Date32Type.Default, Date64Type.Default,
            new Time32Type(TimeUnit.Second), new Time64Type(TimeUnit.Nanosecond), new TimestampType(TimeUnit.Millisecond, "UTC"), DurationType.Microsecond, new Decimal128Type(20, 3),
            StringType.Default, BinaryType.Default, StringViewType.Default, BinaryViewType.Default, new FixedSizeBinaryType(5),
        ];
        Schema schema = new([new Field("n", Int32Type.Default, false), .. types.Select(static (t, i) => new Field($"c{i}", t, true))], null);
        using NativeStructBuilder rows = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        const int Count = 200;
        for (int i = 0; i < Count; i++)
        {
            ((NativeFixedWidthBuilder<int>)rows.Children[0]).Append(i);
            foreach (NativeColumnBuilder column in rows.Children.AsSpan(1))
            {
                if (i % 3 == 0) column.AppendNull();
                else column.AppendDefault();
            }
        }
        rows.EndStructs(Count);
        using RecordBatch batch = rows.ExportBatch(schema);
        MemoryBatchSource source = new("types", schema, [batch]);
        LogicalPlan plan = LogicalPlan.NewFilter(Scan(source.Schema), Bin(BinaryOp.GtEq, Col("n"), Int(100)));
        plan = Project(plan, [("n", Col("n")), .. types.Select(static (_, i) => ($"kept{i}", Col($"c{i}"))),
            .. types.Select(static (_, i) => ($"chosen{i}", ScalarExpr.NewConditional(Bin(BinaryOp.Lt, Col("n"), Int(150)), Col($"c{i}"), Lit(LiteralValue.NewNull(LogicalTypes.Null)))))]);
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)]);
        using IBatchStream stream = query.Execute();
        using RecordBatch result = (await stream.ReadNextRecordBatchAsync())!;
        Assert.Equal(100, result.Length);
        for (int c = 0; c < types.Length; c++)
        {
            IArrowType expected = types[c] switch { StringType => StringViewType.Default, BinaryType => BinaryViewType.Default, var t => t };
            foreach (var (at, rowsWith) in ((int, int)[])[(1 + c, 100), (1 + types.Length + c, 50)])
            {
                IArrowArray column = result.Column(at);
                Assert.True(ValueTypes.Same(expected, column.Data.DataType), $"{types[c].Name} came as {column.Data.DataType.Name}");
                for (int i = 0; i < 100; i++) Assert.Equal(types[c] is NullType || i >= rowsWith || (i + 100) % 3 == 0, column.IsNull(i));
            }
        }
        Assert.Null(await stream.ReadNextRecordBatchAsync());
    }

    [Fact]
    public void AFilterOnANull_KeepsNothing()
    {
        ScalarExpr nothing = Lit(LiteralValue.NewNull(LogicalTypes.Null));
        Row[] rows = [new Row(1, null, null, null, null, null, null, null, true, null, null, null)];
        foreach (ScalarExpr predicate in (ScalarExpr[])[nothing, Lit(LiteralValue.NewNull(LogicalTypes.Boolean)), ScalarExpr.NewCoalesce(ListModule.OfArray([nothing, nothing]))])
            Assert.Empty(WithRows(new Random(3), rows, source => Tables.Run(LogicalPlan.NewFilter(Scan(), predicate), source)));
    }

    internal static LogicalType Decimal(int precision, int scale) => LogicalType.NewArrow(new Decimal128Type(precision, scale));

    /// <summary>Decimals of one scale chosen or cast to more digits have the type of more digits; a cast to fewer looks at each value.</summary>
    [Fact]
    public void DecimalsOfOneScale_TakeTheTypeOfMoreDigits()
    {
        Schema schema = new([new Field("few", new Decimal128Type(3, 2), true), new Field("many", new Decimal128Type(20, 2), true)], null);
        using NativeStructBuilder rows = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        ((NativeFixedWidthBuilder<Int128>)rows.Children[0]).AppendNull();
        ((NativeFixedWidthBuilder<Int128>)rows.Children[1]).Append(9_999_999);
        rows.EndStructs(1);
        using RecordBatch batch = rows.ExportBatch(schema);
        MemoryBatchSource source = new("decimals", schema, [batch]);
        ScalarExpr few = Col("few"), many = Col("many"), isNull = ScalarExpr.NewUnary(UnaryOp.IsNull, few);
        // Tables.Run compares each column's type with the inferred one.
        Assert.Equal([99_999.99m, 99_999.99m, null, 99_999.99m], Tables.Run(Project(Scan(source.Schema),
            ("coalesced", ScalarExpr.NewCoalesce(ListModule.OfArray([few, many]))), ("chosen", ScalarExpr.NewConditional(isNull, many, few)),
            ("widened", ScalarExpr.NewCast(few, Decimal(9, 2), true)), ("wider", ScalarExpr.NewCast(many, Decimal(38, 2), false))), source).Single());
        LogicalPlan Narrowed(bool strict) => Project(Scan(source.Schema), ("x", ScalarExpr.NewCast(many, Decimal(3, 2), strict)));
        Assert.Equal([null], Tables.Run(Narrowed(false), source).Single());
        Assert.Equal("99999.99 does not fit Decimal(3, 2): CAST(col(\"many\") AS Decimal128(3, 2) STRICT)", Assert.Throws<OverflowException>(() => Tables.Run(Narrowed(true), source)).Message);
    }

    /// <summary>A read that failed or was cancelled lost its rows: the reads after it fail too, never going on with the rows behind.</summary>
    [Fact]
    public async Task AfterAReadThatFailed_NoRowsCome()
    {
        Row[] rows = [.. Enumerable.Range(0, 10).Select(static i => new Row(i, null, null, null, null, null, null, null, null, null, null, null))];
        List<RecordBatch> batches = Tables.Batches(new Random(5), rows);
        MemoryBatchSource source = new("rows", batches[0].Schema, batches);
        Counting failing = new(source, times: 5) { FailsAt = 3 };
        using (IBatchStream stream = CompiledQuery.Create(Scan(), [SourceBinding.NewTable(failing)]).Execute())
        {
            for (int i = 0; i < 3; i++) Assert.Equal("the third read", (await Assert.ThrowsAsync<IOException>(async () => await stream.ReadNextRecordBatchAsync())).Message);
            Assert.Equal(1, failing.Closed);
        }
        using (IBatchStream stream = CompiledQuery.Create(Scan(), [SourceBinding.NewTable(source)]).Execute())
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await stream.ReadNextRecordBatchAsync(new CancellationToken(true)));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await stream.ReadNextRecordBatchAsync());
        }
        foreach (RecordBatch batch in batches) batch.Dispose();
    }

    [Fact]
    public void ASourceThatBreaksItsWord_IsNamed()
    {
        Int64Array wrong = new Int64Array.Builder().Append(1).Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        Schema declared = new([new Field("a", Int32Type.Default, true)], null);
        using RecordBatch batch = new(declared, [wrong], 1);
        MemoryBatchSource source = new("liar", declared, [batch]);
        var error = Assert.Throws<InvalidDataException>(() => Tables.Run(Scan(source.Schema), source));
        Assert.Contains("'liar' gave column 'a' as int64, not int32", error.Message);
    }

    /// <summary>What is made of each row's list is no aggregate of the rows: a projection of it is not taken for one row.</summary>
    [Fact]
    public void AnAggregateOfAListsItems_IsNoneOfTheRows()
    {
        ScalarExpr OfItems(ScalarExpr list) => Fn(ScalarFunction.ListEval, list, Agg(AggKind.Median, Col("")));
        Assert.False(ScalarExprOps.containsAggregation(OfItems(Col("l"))));
        Assert.True(ScalarExprOps.containsAggregation(OfItems(Agg(AggKind.List, Col("x")))));
    }

    /// <summary>A function of whole columns is given the rows that are asked for alone, those of a branch and behind a filter, and its values come out in their rows.</summary>
    [Fact]
    public void AFunctionOfWholeColumns_IsCalledForTheRowsAskedFor()
    {
        Random random = new(7);
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(_ => Tables.Random(random, 0.2))];
        ScalarExpr call = Call(static columns => Joined((StringViewArray)columns[0], (Int32Array)columns[1]));
        LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(0))), ("T", Col("T")), ("I", Col("I")),
            ("all", call), ("some", ScalarExpr.NewConditional(Bin(BinaryOp.Gt, Col("I"), Int(2)), call, Lit(LiteralValue.NewNull(LogicalTypes.String)))));
        List<object?[]> found = WithRows(random, rows, source => Tables.Run(plan, source));
        Row[] kept = [.. rows.Where(static r => r.I >= 0)];
        Assert.Equal(kept.Length, found.Count);
        foreach (var (row, values) in kept.Zip(found))
        {
            string? joined = row.T is null ? null : row.T + row.I;
            Assert.Equal(joined, values[2]);
            Assert.Equal(row.I > 2 ? joined : null, values[3]);
        }
        LogicalPlan wrong = Project(Scan(), ("x", Call(static columns => columns[1].Length > 1 ? new StringViewArray.Builder().AppendNull().Build(PooledArrowAllocator.Instance) : Joined((StringViewArray)columns[0], (Int32Array)columns[1]))));
        Assert.Contains("The function f gave 1 values", Assert.Throws<InvalidOperationException>(() => WithRows(random, rows, source => Tables.Run(wrong, source))).Message);

        ScalarExpr Call(Func<IReadOnlyList<IArrowArray>, IArrowArray> function) => ScalarExpr.NewUdf("f", ListModule.OfSeq([Col("T"), Col("I")]), LogicalTypes.String, UdfInvoker.NewMultiBatch(function, typeof(string)));

        static StringViewArray Joined(StringViewArray texts, Int32Array numbers)
        {
            StringViewArray.Builder builder = new();
            for (int i = 0; i < texts.Length; i++)
            {
                if (texts.IsNull(i)) builder.AppendNull();
                else builder.Append(texts.GetString(i) + numbers.GetValue(i));
            }
            return builder.Build(PooledArrowAllocator.Instance);
        }
    }
}
