using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.IR.Passes;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// Turns a plan into <see cref="Stage"/>s: names into registers, expressions into programs. Projections and renames only
/// say which register a name is; an aggregation or a sort ends a stage, and what is above it reads its columns in another.
/// Everything the engine does not run is collected, then refused at once.
/// </summary>
internal sealed partial class PlanBinder
{
    /// <summary>A pipeline as it is bound.</summary>
    private sealed class Draft(List<string> unsupported)
    {
        public ExpressionBinder Expressions { get; private init; } = new(unsupported);

        public List<SourceColumn> Columns { get; private set; } = [];

        public List<(long Skip, long Take)> Limits { get; } = [];

        /// <summary>Where its rows come from, if from a source.</summary>
        public IBatchSource? Source { get; set; }

        /// <summary>What the source filters its rows by itself.</summary>
        public ScalarExpr? Filter { get; set; }

        /// <summary>The node that reads it, where what is read is to be told (<see cref="PlanReads"/>).</summary>
        public LogicalPlan? Scan { get; set; }

        /// <summary>The slot of that source.</summary>
        public int Slot { get; set; } = -1;

        /// <summary>Whether the plan leans on the order the source says its rows come in: known once every join is bound.</summary>
        public bool InOrder { get; set; }

        /// <summary>Whether its source is read from the last row to the first.</summary>
        public bool FromEnd { get; set; }

        /// <summary>The join whose rows it reads, where that merges two inputs; they enter the stage here.</summary>
        public MergeDraft? Merge { get; set; }

        /// <summary>The grouping whose groups it reads, where that is done as its rows come; they enter the stage here.</summary>
        public GroupDraft? Grouped { get; set; }

        /// <summary>The rows it reads, where those come from the end with rows of equal keys to be turned back; they enter the stage here.</summary>
        public TurnDraft? Turned { get; set; }

        /// <summary>What it was up to a limit, where that is stages of its own whose rows enter the stage here (<see cref="CutBehind"/>).</summary>
        public Draft? Limited { get; set; }

        /// <summary>The last pipeline of the stage whose rows it reads, if it reads one's.</summary>
        public Draft? Reads { get; set; }

        /// <summary>Whether that stage is of windows, and no one else reads it.</summary>
        public bool OwnsWindows { get; set; }

        /// <summary>The pipelines whose rows it takes, one after another (none: rows enter the stage at it).</summary>
        public Draft[] Inputs
        {
            get;
            set
            {
                field = value;
                Behind = value.Length == 0 ? 0 : 1 + value.Max(static d => d.Behind);
            }
        } = [];

        /// <summary>How many pipelines lie before it in its stage, one behind another: each runs within the call of the one that gives it its rows.</summary>
        public int Behind { get; private set; }

        /// <summary>When another takes its rows: the registers it reads as its columns.</summary>
        public int[] Given { get; set; } = [];

        /// <summary>Which rows of the stage it reads, where that is a join's build side.</summary>
        public BuildRows Part { get; set; }

        /// <summary>The join it ends in, if it does: the end of the build side's stage, and the rest of it but for the numbers known later.</summary>
        public (Draft Build, JoinProbe Join)? Probe { get; set; }

        /// <summary>The lists or the cells it ends in, if it does: the next pipeline takes a row for each.</summary>
        public ManyEnd? Many { get; set; }

        /// <summary>Its steps that keep rows by a join, with the end of the build side's stage.</summary>
        public List<(JoinStep Step, Draft Build)> Kept { get; } = [];

        /// <summary>How many joins it probes.</summary>
        public int Joins { get; set; }

        /// <summary>What gathers its rows, where a stage ends; null for the last one, and where another takes them.</summary>
        public StageSink? Sink { get; set; }

        /// <summary>Whether it gives the rows of a stage as they are.</summary>
        public bool IsUntouched => Reads is not null && Expressions.Steps.Count == 0;

        /// <summary>A register for the next column of what it reads (that which holds it: <see cref="ExpressionBinder.Held"/>).</summary>
        public int Read(int register)
        {
            int held = Expressions.Held(register);
            Columns.Add(new(Columns.Count, "", Expressions.TypeOf(held), held));
            return register;
        }

        /// <summary>
        /// Makes what it is up to the step at <paramref name="limit"/>, a limit, a draft of its own (<see cref="Limited"/>), whose rows this one, still what others
        /// know it as, then reads: the registers stay what they are, and every one there was up to there is a column (those no one reads go with <see cref="Execution.Pipeline.Pruned"/>).
        /// </summary>
        public void CutBehind(int limit)
        {
            Draft first = new(unsupported)
            {
                Expressions = Expressions.TakeFirst(limit + 1), Columns = Columns, Source = Source, Filter = Filter, Scan = Scan, Slot = Slot, InOrder = InOrder, FromEnd = FromEnd,
                Merge = Merge, Grouped = Grouped, Turned = Turned, Limited = Limited, Reads = Reads, Inputs = Inputs, Part = Part, Joins = Joins,
            };
            first.Limits.AddRange(Limits);
            first.Kept.AddRange(Kept.Where(k => first.Expressions.Steps.Contains(k.Step)));
            Kept.RemoveAll(first.Kept.Contains);
            (Source, Filter, Scan, Slot, InOrder, FromEnd, Merge, Grouped, Turned, Limited, Reads, Inputs, Part) = (null, null, null, -1, false, false, null, null, null, first, null, [], BuildRows.All);
            Columns = [];
            foreach (int register in first.Columns.Select(static c => c.Register).Concat(first.Expressions.Steps.Select(static s => s.Writes)).Where(static r => r >= 0).Distinct()) Read(register);
        }

        /// <summary>Its pipeline when its rows are given as the registers <paramref name="output"/>.</summary>
        /// <param name="output">The registers.</param>
        /// <param name="reads">The stage it reads, by number, or -1.</param>
        /// <param name="probe">The join it ends in.</param>
        /// <param name="many">The lists or the cells it ends in.</param>
        public Pipeline Pipeline(int[] output, int reads, JoinProbe? probe, ManyEnd? many) => Execution.Pipeline.Pruned(new(Source, reads, Inputs.Length == 0, -1, [.. Columns], [.. Expressions.Steps], output,
            [.. Expressions.Literals], Expressions.Registers, Expressions.Predicates, [.. Limits], Joins, Part, probe) { Filter = Filter, InOrder = InOrder, FromEnd = FromEnd, Many = many, Types = Expressions.Steps.Any(static s => s is JoinStep) ? [.. Enumerable.Range(0, Expressions.Registers).Select(Expressions.TypeOf)] : [] }, Expressions.StorageOf, Sink is not null, Expressions.HeldNarrow);
    }

    /// <summary>The rows of a plan node: the pipeline that gives them, and their columns there.</summary>
    private sealed record Bound(Draft Draft, Scope Scope)
    {
        public ExpressionBinder Expressions => Draft.Expressions;
    }

    private readonly IReadOnlyList<SourceBinding> _sources;
    private PlanReads? _reads; // what is told of the scans and the filters, if it is asked for
    private IBatchSource? _round; // the source with other rows each time the plan is run, if one is
    private readonly List<string> _unsupported = [];
    private readonly Dictionary<int, int> _uses = []; // of each Shared subplan, by id
    private readonly Dictionary<int, (Bound Rows, SourceColumn[] Columns)?> _shared = []; // those bound: as the first of its readers has them (null: not supported)

    private readonly RowEstimates _estimates;
    private readonly JoinSide? _build;
    private readonly HashSet<int> _inOrder; // the slots of the sources whose said order the plan leans on: the caller's, and those of the joins that merge, the groupings done as the rows come and the sorts left out
    private readonly List<Draft> _scans = [];
    private readonly RowOrders _orders;
    private readonly bool _merge, _group, _threads;
    private int _merged, _grouped, _numbered;
    private int _limited; // the limits the stages being made lie behind, one within another
    private readonly Dictionary<LogicalPlan, int> _sharedInputs = new(ReferenceEqualityComparer.Instance); // the nodes that are the input of a Shared subplan, with its id
    private readonly HashSet<LogicalPlan> _leftOut = new(ReferenceEqualityComparer.Instance); // the sorts of rows that come in their order as it is

    private PlanBinder(IReadOnlyList<SourceBinding> sources, JoinSide? build, IReadOnlyCollection<int> inOrder, bool merge, bool group, bool threads) =>
        (_sources, _estimates, _orders, _build, _inOrder, _merge, _group, _threads) = (sources, new([.. sources]), new([.. sources]), build, [.. inOrder], merge, group, threads);

    /// <summary>
    /// A grouping bound to be done as its rows come: the end of the pipelines that give them, what its groups are made of, and the
    /// registers of its keys there in the order the rows are known to come sorted by them, with the names of those columns, how each is
    /// sorted, and the table that says so where the rows are checked to come so.
    /// </summary>
    private sealed record GroupDraft(Draft Input, AggregateSink Sink, int[] Keys, string[] Names, SortKey[] Order, string? Checks);

    /// <summary>
    /// Rows bound to be read from the last to the first, each run of them equal in some keys then turned back: the end of the pipelines that
    /// give them so, what they give the one that reads them (its columns), and the registers of the keys.
    /// </summary>
    private sealed record TurnDraft(Draft Input, int[] Given, int[] Keys);

    /// <summary>
    /// A join bound as a merge of its inputs: the ends of the two sides, what each gives the pipeline that reads the join (its columns,
    /// the left one's first), the registers of the keys in the order merged by, and for each side whose rows are checked to come so the table that says it.
    /// Of an as-of join also its <c>by</c> keys, as registers.
    /// </summary>
    private sealed record MergeDraft(Draft Left, Draft Right, int[] LeftGiven, int[] RightGiven, int[] LeftKeys, int[] RightKeys, (string Left, string Right)[] Names, SortKey[] Order, MergeKind Kind, bool NullsEqual, string? ChecksLeft, string? ChecksRight, NearestKeys? Nearest = null);

    /// <summary>The stages of <paramref name="plan"/> and its columns, no join merging its inputs, no grouping done as its rows come and no sort left out.</summary>
    /// <inheritdoc cref="Bind(LogicalPlan, IReadOnlyList{SourceBinding}, JoinSide?, IReadOnlyCollection{int}?, bool, bool, out int[], out int, out int, out int, bool, IBatchSource, PlanReads)"/>
    public static (Stage[] Stages, Schema Schema) Bind(LogicalPlan plan, IReadOnlyList<SourceBinding> sources, JoinSide? build = null, IReadOnlyCollection<int>? inOrder = null) =>
        Bind(plan, sources, build, inOrder, merge: false, group: false, out _, out _, out _, out _);

    /// <param name="plan">The plan.</param>
    /// <param name="sources">The sources its scans read, by slot.</param>
    /// <param name="build">The side every join builds, to try both; null: the one estimated smaller.</param>
    /// <param name="inOrder">The slots of the sources whose said order the plan leans on (the optimizer left a Sort out for it): they are read with it checked.</param>
    /// <param name="merge">Whether joins of inputs in the order of their keys merge them (<see cref="EngineOptions.Merge"/>, unless refused): every one that can, whatever the rows of its sides; an estimate is asked only for which of two sides in opposite orders is read from its end.</param>
    /// <param name="group">Whether groupings of rows that come group after group are done as the rows come (<see cref="EngineOptions.Group"/>, unless refused): every one that can be.</param>
    /// <param name="leaned">The slots of the sources read in the order they say: the caller's, and those the merged joins, the groupings done as their rows come and the sorts left out lean on.</param>
    /// <param name="merged">How many joins merge.</param>
    /// <param name="grouped">How many groupings are done as their rows come.</param>
    /// <param name="numbered">How many numberings aggregates of the rows of one value each find their states by (<see cref="CompiledQuery.Numbered"/>).</param>
    /// <param name="threads">Whether several threads will run it: what comes behind a limit is then cut off from it where it would keep them from the work (<see cref="CutLimits"/>).</param>
    /// <param name="round">The source with other rows each time the plan is run (<see cref="LastingStages"/>): a join builds the side that does not read it, where it may; null: none is.</param>
    /// <param name="reads">Is told what is read of each source, and by which filter; null: no one asks.</param>
    /// <exception cref="UnsupportedPlanException">Parts of the plan the engine does not run, all of them named.</exception>
    /// <exception cref="ArgumentException">A source to be read in the order it says is none of the plan's, or says no order.</exception>
    public static (Stage[] Stages, Schema Schema) Bind(LogicalPlan plan, IReadOnlyList<SourceBinding> sources, JoinSide? build, IReadOnlyCollection<int>? inOrder, bool merge, bool group, out int[] leaned, out int merged, out int grouped, out int numbered, bool threads = false, IBatchSource? round = null, PlanReads? reads = null)
    {
        inOrder ??= [];
        foreach (int slot in inOrder)
        {
            // A plan and the slots it leans on come from one optimization, and hold for its sources. One that says no order is told here;
            // one that says another order is not.
            if ((uint)slot >= (uint)sources.Count || sources[slot] is not SourceBinding.Table { source: var table })
                throw new ArgumentException($"The plan leans on the row order of the source in slot {slot}, which is no table of the query.", nameof(inOrder));
            if (table is not ISourceOrdering { RowOrder.IsEmpty: false })
                throw new ArgumentException($"The plan leans on the order the rows of '{table.Name}' come in, but that source says none: the plan was made for another source.", nameof(inOrder));
        }
        plan = FieldReads.apply(plan);
        if (reads is not null) reads.Plan = plan = PlanText.distinctNodes(plan);
        PlanBinder binder = new(sources, build, inOrder, merge, group, threads) { _round = round, _reads = reads };
        binder.CountShared(plan);
        binder._estimates.Read(plan);
        Bound? result = binder.Node(plan);
        foreach (var (name, _, why) in result?.Scope.Columns ?? [])
        {
            if (why is not null) binder._unsupported.Add($"Result: {why}");
        }
        if (binder._unsupported.Count > 0 || result is null) throw new UnsupportedPlanException(binder._unsupported);
        foreach (Draft scan in binder._scans) scan.InOrder = binder._inOrder.Contains(scan.Slot);
        (leaned, merged, grouped, numbered) = ([.. binder._inOrder.Order()], binder._merged, binder._grouped, binder._numbered);
        Stage[] stages = binder.Stages(result.Draft, [.. result.Scope.Columns.Select(static c => c.Register)]);
        return (stages, new Schema([.. result.Scope.Columns.Select(c => new Field(c.Name, ValueTypes.AsViews(result.Expressions.TypeOf(c.Register)), true))], null));
    }

    private void CountShared(LogicalPlan plan)
    {
        if (plan is LogicalPlan.Shared shared)
        {
            int uses = _uses.GetValueOrDefault(shared.id);
            _uses[shared.id] = uses + 1;
            _sharedInputs[shared.input] = shared.id;
            if (uses > 0) return; // its input has been looked at
        }
        foreach (LogicalPlan input in LogicalPlanOps.getInputs(plan)) CountShared(input);
    }

    /// <summary>The stages that give the rows of <paramref name="last"/>, each after those it reads.</summary>
    private Stage[] Stages(Draft last, int[] result)
    {
        // Each after those it gets rows from or probes; what nobody reads (beneath a limit of no rows, say) is not among them.
        if (_threads && _limited < MostWithin) CutLimits(last);
        List<Draft> drafts = Reached(last);
        Draft[] ends = [.. drafts.Where(d => d.Sink is not null || d == last)];
        Dictionary<Draft, int> stageOf = ends.Index().ToDictionary(static e => e.Item, static e => e.Index);
        // From the last back: each computes what those behind it read.
        Dictionary<Draft, HashSet<int>> read = ends.ToDictionary(static d => d, static _ => (HashSet<int>)[]);
        Dictionary<Draft, StageSink?> sinks = [];
        Dictionary<Draft, Pipeline> pipelines = [];
        Dictionary<Draft, Draft> next = [];
        foreach (Draft draft in Enumerable.Reverse(drafts))
        {
            int[] output;
            JoinProbe? probe = null;
            ManyEnd? many = null;
            bool[] referred = [];
            if (next.TryGetValue(draft, out Draft? taker))
            {
                // A join's build side gives the columns behind its own.
                int[] taken = Ordinals(pipelines[taker]);
                int[] carried = [.. taken.Where(o => o < draft.Given.Length)];
                output = [.. carried.Select(o => draft.Given[o])];
                referred = Referred(carried);
                if (draft.Probe is var (build, join))
                {
                    int[] built = join.Joins ? [.. taken.Where(o => o >= draft.Given.Length).Select(o => o - draft.Given.Length)] : [];
                    read[build].UnionWith(built);
                    probe = join with { Table = stageOf[build], Built = built, Referred = Referred([.. built.Select(o => o + draft.Given.Length)]) };
                }
                // What is made of a row comes behind the row's columns, where it is read.
                many = draft.Many?.Taken([.. taken.Where(o => o >= draft.Given.Length).Select(o => o - draft.Given.Length)]);

                // Of the columns the next pipeline takes, those whose lists it reads by their rows alone.
                bool[] Referred(int[] ordinals) => [.. ordinals.Select(o => pipelines[taker].Columns.Where(c => c.Ordinal == o).All(c => pipelines[taker].TakesReferred(c.Register)))];
            }
            else
            {
                sinks[draft] = draft.Sink?.Pruned(read[draft]);
                output = sinks[draft]?.Inputs ?? result;
            }
            foreach (var (step, build) in draft.Kept) step.Table = stageOf[build];
            Pipeline pipeline = draft.Pipeline(output, draft.Reads is null ? -1 : stageOf[draft.Reads], probe, many) with { Referred = referred };
            if (draft.Merge is { } merge) pipeline = pipeline with { Entry = Merged(merge, pipeline) };
            if (draft.Grouped is { } grouped) pipeline = pipeline with { Entry = Grouped(grouped, pipeline) };
            if (draft.Turned is { } turned) pipeline = pipeline with { Entry = Turned(turned, pipeline) };
            if (draft.Limited is { } limited)
            {
                int[] given = [.. pipeline.Given.Select(static c => c.Register)];
                _limited++;
                pipeline = pipeline with { Entry = new LimitedInput(Stages(limited, given), SchemaOf(limited, given)) };
                _limited--;
            }
            if (draft.Reads is not null) read[draft.Reads].UnionWith(pipeline.Columns.Select(static c => c.Ordinal).Where(static o => o != SourceColumn.RowNumber));
            foreach (Draft input in draft.Inputs) next.Add(input, draft);
            pipelines.Add(draft, pipeline);
            if (draft.Scan is not null) _reads?.Pipelines[draft.Scan] = pipeline;
        }
        ILookup<Draft, Draft> ofEnd = drafts.ToLookup(End);
        return [.. ends.Select(StageOf)];

        Stage StageOf(Draft end)
        {
            Draft[] own = [.. ofEnd[end]];
            return new([.. own.Select(Placed)], sinks[end]);

            Pipeline Placed(Draft draft)
            {
                Pipeline pipeline = pipelines[draft];
                return pipeline with
                {
                    ChecksOneRow = draft.Reads?.Sink is AggregateSink { Keys: [] } && pipeline.Steps.Any(static s => s is CountCheckStep { Always: true }),
                    Next = next.TryGetValue(draft, out Draft? taker) ? own.IndexOf(taker) : -1,
                    // Its columns as the pipelines before it give them: those read alone.
                    Columns = pipeline.Enters ? pipeline.Columns : [.. pipeline.Columns.Select(static (c, i) => c with { Ordinal = i })],
                };
            }
        }

        Draft End(Draft draft) => next.TryGetValue(draft, out Draft? taker) ? End(taker) : draft;

        // The two sides of a merged join, each as stages of its own that give the columns read of it and its keys, each register once.
        MergeJoin Merged(MergeDraft merge, Pipeline reader)
        {
            int ofLeft = merge.LeftGiven.Length;
            int[] taken = Ordinals(reader);
            // (The numbers of the join's rows, where the reader numbers them, are no column of a side.)
            int[] left = [.. taken.Where(o => o != SourceColumn.RowNumber && o < ofLeft).Select(o => merge.LeftGiven[o]).Concat(merge.LeftKeys).Concat(merge.Nearest?.Left ?? []).Distinct()];
            int[] right = [.. taken.Where(o => o >= ofLeft).Select(o => merge.RightGiven[o - ofLeft]).Concat(merge.RightKeys).Concat(merge.Nearest?.Right ?? []).Distinct()];
            return new(Stages(merge.Left, left), SchemaOf(merge.Left, left), Stages(merge.Right, right), SchemaOf(merge.Right, right),
                [.. merge.LeftKeys.Select(k => left.IndexOf(k))], [.. merge.RightKeys.Select(k => right.IndexOf(k))], merge.Names, merge.Order, merge.Kind, merge.NullsEqual,
                [.. taken.Select(o => o == SourceColumn.RowNumber ? (false, -1) : o < ofLeft ? (false, left.IndexOf(merge.LeftGiven[o])) : (true, right.IndexOf(merge.RightGiven[o - ofLeft])))], merge.ChecksLeft, merge.ChecksRight,
                merge.Nearest is { } nearest ? nearest with { Left = [.. nearest.Left.Select(k => left.IndexOf(k))], Right = [.. nearest.Right.Select(k => right.IndexOf(k))] } : null);
        }

        // The input of a grouping done as its rows come, as stages of its own that give what the groups are made of: the keys, and the
        // values of the aggregates the reader reads.
        GroupedInput Grouped(GroupDraft group, Pipeline reader)
        {
            int[] taken = Ordinals(reader);
            AggregateSink sink = (AggregateSink)group.Sink.Pruned(taken.Where(static o => o != SourceColumn.RowNumber).ToHashSet());
            int[] inputs = sink.Inputs;
            return new(Stages(group.Input, inputs), SchemaOf(group.Input, inputs), sink, taken, [.. group.Keys.Select(k => inputs.IndexOf(k))], group.Names, group.Order, group.Checks);
        }

        // The rows read from the end, as stages of their own that give the columns read of them and the keys whose ties are turned back.
        TurnedInput Turned(TurnDraft turned, Pipeline reader)
        {
            int[] taken = [.. reader.Given.Select(static c => c.Ordinal)];
            int[] given = [.. taken.Select(o => turned.Given[o]).Concat(turned.Keys).Distinct()];
            return new(Stages(turned.Input, given), SchemaOf(turned.Input, given), [.. turned.Keys.Select(k => given.IndexOf(k))], [.. taken.Select(o => given.IndexOf(turned.Given[o]))], reader.MostRows, reader.MostRows is not null || reader.Counts);
        }

        // The columns a pipeline reads, by their number in what it reads.
        static int[] Ordinals(Pipeline pipeline) => [.. pipeline.Columns.Select(static c => c.Ordinal)];

        static Schema SchemaOf(Draft side, int[] registers) => new([.. registers.Select((r, i) => new Field($"c{i}", ValueTypes.AsViews(side.Expressions.TypeOf(r)), true))], null);
    }

    /// <summary>The rows of a node, its steps added after its input's; null below a node that is not supported.</summary>
    // (Optimized from the first call: unoptimized its frame takes kilobytes, and a plan of a thousand set operations is as many of them deep. Run once a node, it has no use for a profile.)
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private Bound? Node(LogicalPlan plan)
    {
        Depth.check();
        if (ReadFromEnd(plan, out Bound? turned)) return turned;
        switch (plan)
        {
            case LogicalPlan.Scan scan:
            {
                Bound? table = Scan(scan.source, scan.schema);
                if (_reads is not null) table?.Draft.Scan = scan;
                return table is not null && _window is var (skip, take) ? Limited(table, skip, take) : table;
            }

            case LogicalPlan.Empty empty:
            {
                Draft none = new(_unsupported);
                return new(none, new([.. empty.schema.Fields.Select(f => Column(f, "Empty", none.Expressions.Column))]));
            }

            case LogicalPlan.Shared shared:
                return _uses[shared.id] == 1 ? Node(shared.input) : Shared(shared.id, shared.input);

            case LogicalPlan.Filter filter:
            {
                if (Node(filter.input) is not { } input) return null;
                if (ReadsOtherRows(filter.predicate))
                {
                    var (all, taken) = Windowed(input, [filter.predicate], "Filter");
                    if (taken[0] is { } over) Keep(all, over);
                    return Without(all, input.Scope.Columns.Count);
                }
                ScalarExpr? left = LeftBySource(input, filter.predicate);
                _reads?.Left[filter] = left;
                if (left is not null) Keep(input, left);
                return input;

                // The rows a predicate is true for, where it is supported (else noted).
                static void Keep(Bound rows, ScalarExpr predicate)
                {
                    if (rows.Expressions.BindPredicate(predicate, rows.Scope, "Filter") is not { } kept) return;
                    AskForLeading(rows, predicate);
                    rows.Expressions.Steps.Add(new FilterStep(kept));
                }
            }

            // Aggregates beside a column with a value of each row are of all rows, for each of them.
            case LogicalPlan.Project project when project.projections.Any(static p => HasAggregate(p.Item2)) && !project.projections.Any(static p => !HasAggregate(p.Item2) && ReadsRow(p.Item2)):
                return Node(project.input) is { } rows ? Aggregation([], [.. project.projections.Select(static p => (p.Item1, p.Item2))], null, false, rows, "Project") : null;

            case LogicalPlan.GroupBy group:
            {
                // The groups several nodes read are kept whole: nothing is gained by making them as the rows come. (By the node, wherever
                // it stands: what the orders are told of it holds for every place it is read at.)
                bool asRowsCome = _group && !(_sharedInputs.TryGetValue(plan, out int id) && _uses[id] > 1);
                if (Node(group.input) is not { } input) return null;
                (string, ScalarExpr)[] keys = [.. group.keys.Zip(IrOps.InferSchema(plan).Fields, static (key, field) => (field.Name, key))];
                return Aggregation(keys, [.. group.aggs.Select(static a => (a.Item1, a.Item2))], group.having?.Value, group.maintainOrder, input, "GroupBy", asRowsCome: asRowsCome ? group : null);
            }

            case LogicalPlan.GroupingSets sets:
                return Node(sets.input) is { } grouped ? GroupingSets(sets.spec, grouped, IrOps.InferSchema(plan)) : null;

            case LogicalPlan.Sort sort:
            {
                if (Node(sort.input) is not { } unsorted) return null;
                // Rows that come in its order as joins are merged and groups made leave nothing to sort: it would hold them all again.
                if ((_merge || _group) && _orders.Sorted(sort, out int leaned))
                {
                    if (leaned >= 0) _inOrder.Add(leaned);
                    _leftOut.Add(sort);
                    _orders.LeavesOut(sort);
                    return unsorted;
                }
                return Sort([.. sort.orderings], unsorted);
            }

            // The first of a sort's rows by some columns (SQL's DISTINCT ON): only rows that may be the first of theirs are sorted.
            case LogicalPlan.Distinct { keep.IsFirst: true, subset.Value: var of, input: LogicalPlan.Sort sort } distinct when !((_merge || _group) && _orders.Sorted(sort, out _)):
                return Node(sort.input) is { } some ? Distinct(Sort([.. sort.orderings], some, firstOf: [.. of]), [.. of], distinct.keep, distinct.maintainOrder) : null;

            case LogicalPlan.Distinct { subset: null, keep: { IsNone: false, IsLast: false }, input: LogicalPlan.Union both } once:
                return Union(both, once: true) is { } every ? Distinct(every, null, once.keep, once.maintainOrder) : null;

            case LogicalPlan.Distinct distinct:
                return Node(distinct.input) is { } repeated ? Distinct(repeated, distinct.subset is null ? null : [.. distinct.subset.Value], distinct.keep, distinct.maintainOrder) : null;

            case LogicalPlan.Union union:
            {
                if (Union(union, once: !union.isAll) is not { } all) return null;
                return union.isAll ? all : Distinct(all, null, DistinctKeep.First, inOrder: true);
            }

            case LogicalPlan.WithRowIndex numbered:
            {
                if (Node(numbered.input) is not { } input) return null;
                // Rows are numbered as they enter a stage: a step before that may leave some out.
                if (input.Expressions.Steps.Any(static s => s is SelectingStep) || input.Draft.Inputs.Length > 0) input = Kept(input);
                int register = input.Expressions.Column(numbered.name, UInt32Type.Default);
                input.Draft.Columns.Add(new(SourceColumn.RowNumber, numbered.name, UInt32Type.Default, register, numbered.offset?.Value ?? 0));
                return input with { Scope = new([(numbered.name, register, null), .. input.Scope.Columns]) };
            }

            // Lists of the numbers up to a count, made to be taken apart: the counts say it all.
            case LogicalPlan.Explode { columns: { Length: 1, Head: var name }, input: LogicalPlan.Project made } explode
                when made.projections.Where(p => p.Item1 == name).ToArray() is [{ Item2: ScalarExpr.Function { func.IsListIndices: true, args: [var count] } }]:
                return Node(LogicalPlan.NewProject(made.input, ListModule.OfSeq(made.projections.Select(p => p.Item1 == name ? Tuple.Create(name, count) : p)))) is { } counts ? Explode(explode, counts, ofCounts: true) : null;

            case LogicalPlan.Explode explode:
                return Node(explode.input) is { } lists ? Explode(explode, lists) : null;

            case LogicalPlan.Unpivot unpivot:
                return Node(unpivot.input) is { } wide ? Unpivot(unpivot, wide) : null;

            case LogicalPlan.Project project:
            {
                if (Node(project.input) is not { } input) return null;
                var (projected, values) = Windowed(input, [.. project.projections.Select(static p => p.Item2)], "Project");
                return projected with { Scope = new([.. project.projections.Zip(values, (p, value) => (p.Item1, BindOrNone(projected, value, "Project"), (string?)null))]) };
            }

            case LogicalPlan.WithColumns with:
            {
                if (Node(with.input) is not { } input) return null;
                var (all, values) = Windowed(input, [.. with.columns.Select(static c => c.Item2)], "WithColumns");
                List<(string Name, int Register, string? WhyNot)> columns = [.. Without(all, input.Scope.Columns.Count).Scope.Columns];
                foreach (var ((name, _), value) in with.columns.Zip(values))
                {
                    var column = (name, BindOrNone(all, value, "WithColumns"), (string?)null);
                    int at = columns.FindIndex(c => c.Name == name);
                    if (at < 0) columns.Add(column);
                    else columns[at] = column;
                }
                return all with { Scope = new(columns) };
            }

            case LogicalPlan.Rename rename:
            {
                if (Node(rename.input) is not { } input) return null;
                Dictionary<string, string> names = rename.existingNames.Zip(rename.newNames).ToDictionary(static n => n.First, static n => n.Second);
                return input with { Scope = new([.. input.Scope.Columns.Select(c => c with { Name = names.GetValueOrDefault(c.Name, c.Name) })]) };
            }

            case LogicalPlan.SkipLast shorter:
                return Node(shorter.input) is { } longer ? Behind(longer, new EndSink(Columns(longer), long.MaxValue, long.MaxValue, shorter.count)) : null;

            case LogicalPlan.Reverse { input: LogicalPlan.Reverse twice }:
                return Node(twice.input);

            case LogicalPlan.Reverse back:
                return Node(back.input) is { } forth ? Behind(forth, new KeepSink(Columns(forth), turned: true)) : null;

            // The first rows of those turned round are the last ones, turned round: no more are held. And the last are the first.
            case LogicalPlan.Limit { input: LogicalPlan.Reverse of, offset: >= 0, count: > 0 } firsts when firsts.offset <= int.MaxValue:
                return Node(LogicalPlan.NewReverse(LogicalPlan.NewLimit(of.input, -(firsts.offset + firsts.count), firsts.count)));

            case LogicalPlan.Limit { input: LogicalPlan.Reverse of, offset: < 0 } lasts when lasts.count >= -lasts.offset:
                return Node(LogicalPlan.NewReverse(LogicalPlan.NewLimit(of.input, 0, (uint)-lasts.offset)));

            case LogicalPlan.HorizontalConcat side:
                return Node(BesideEachOther([.. side.inputs]));

            case LogicalPlan.Limit limit:
            {
                if (Node(limit.input) is not { } input) return null;
                // Of no rows, nothing beneath needs to run.
                if (limit.count == 0) return Moved(input, new Draft(_unsupported), read: false);
                if (limit.offset < 0)
                {
                    // Of rows sorted for this limit alone the last few are chosen as they come: all of those a limit asks for that goes to the end.
                    if (IsSorted(limit.input) && input.Draft.Reads is { Sink: SortSink all } ordered && all.Trailing(-limit.offset) is { } last)
                    {
                        ordered.Sink = last;
                        if (limit.count >= -limit.offset) return input;
                    }
                    return Behind(input, new EndSink(Columns(input), -limit.offset, limit.count));
                }
                // Of rows sorted for this limit alone no more need be put in order.
                if (IsSorted(limit.input) && input.Draft.Reads is { Sink: SortSink sort } sorted) sorted.Sink = sort.Leading(limit.offset > long.MaxValue - limit.count ? long.MaxValue : limit.offset + limit.count);
                return Limited(input, limit.offset, limit.count);

                // (A sort left out is none: the stage read then is not its own.)
                bool IsSorted(LogicalPlan plan) => plan switch
                {
                    LogicalPlan.Sort s => !_leftOut.Contains(s) && (!s.orderings.IsEmpty || IsSorted(s.input)), // one by nothing is not there
                    LogicalPlan.Project p => IsSorted(p.input),
                    LogicalPlan.WithColumns w => IsSorted(w.input),
                    LogicalPlan.Rename r => IsSorted(r.input),
                    _ => false,
                };
            }

            case LogicalPlan.Join join:
                return Join(join);

            case LogicalPlan.JoinAsOf join:
            {
                Bound? left = Node(join.left), right = Node(join.right);
                return left is null || right is null ? null : Join(join, ToGoOn(left), ToGoOn(right));
            }

            default:
                // What is beneath it is looked at too, for its own parts.
                foreach (LogicalPlan input in LogicalPlanOps.getInputs(plan)) _ = Node(input);
                _unsupported.Add($"{Name(plan)}: the operator");
                return null;
        }
    }

    /// <summary>Notes a part the engine does not run, where the same was not noted yet.</summary>
    internal static void Note(List<string> unsupported, string part)
    {
        if (!unsupported.Contains(part)) unsupported.Add(part);
    }

    private void Note(string part) => Note(_unsupported, part);

    // An expression that is null was refused already.
    private static int BindOrNone(Bound rows, ScalarExpr? e, string node) => e is null ? ExpressionBinder.None : rows.Expressions.Bind(e, rows.Scope, node);

    /// <summary>Whether an expression has a value of its own for each row: it reads a column, or a function of the rows' order, outside of every aggregate.</summary>
    private static bool ReadsRow(ScalarExpr e) => e is ScalarExpr.Column c && ScalarExprOps.ElementOf(c.name) < 0 || e is ScalarExpr.Window || e is ScalarExpr.Function { func: { IsNUnique: false } f } && ScalarExprOps.isFrameFunction(f)
        || e is not (ScalarExpr.Aggregation or ScalarExpr.Function { func.IsNUnique: true }) && OfRow(e).Any(ReadsRow);

    /// <summary>The pipeline that reads what <paramref name="sink"/> makes of the rows of <paramref name="draft"/>, with which their stage ends.</summary>
    private Draft Follow(Draft draft, StageSink sink)
    {
        draft.Sink = sink;
        return new Draft(_unsupported) { Reads = draft };
    }

    /// <summary>
    /// The columns of <paramref name="rows"/> as another pipeline has them, each register once, in the order of
    /// <see cref="Carried"/>. One without a register stays without. <paramref name="read"/>: as what it reads.
    /// </summary>
    private static Bound Moved(Bound rows, Draft to, bool read = true)
    {
        Dictionary<int, int> now = [];
        foreach (int register in Carried(rows))
        {
            int moved = to.Expressions.Column(rows.Expressions, register);
            now.Add(rows.Expressions.Named(register), read ? to.Read(moved) : moved);
        }
        return new(to, rows.Scope.With(now));
    }

    /// <summary>The registers of the columns, each once: those that hold them (<see cref="ExpressionBinder.Held"/>), for nothing is computed of them here.</summary>
    private static int[] Carried(Bound rows) => [.. rows.Scope.Columns.Where(static c => c.Register != ExpressionBinder.None).Select(c => rows.Expressions.Held(c.Register)).Distinct()];

    private static KeptColumn ColumnOf(Bound rows, int register) => new(register, ValueTypes.AsViews(rows.Expressions.TypeOf(register)));

    /// <summary>The columns of the rows as a sink keeps them, each register once.</summary>
    private static KeptColumn[] Columns(Bound rows) => [.. Carried(rows).Select(r => ColumnOf(rows, r))];

    /// <summary>The rows as the pipeline has them that reads what <paramref name="sink"/> makes of them.</summary>
    private Bound Behind(Bound rows, StageSink sink) => Moved(rows, Follow(rows.Draft, sink));

    /// <summary>The rows gathered in order, to be read again or numbered.</summary>
    private Bound Kept(Bound rows) => Behind(rows, new KeepSink(Columns(rows)));

    /// <summary>The most pipelines a stage has behind one another (<see cref="Draft.Behind"/>).</summary>
    private const int MostBehind = 64;

    /// <summary>The rows for another pipeline to take: gathered first where that would lie behind too many already.</summary>
    private Bound ToGoOn(Bound rows) => rows.Draft.Behind >= MostBehind ? Kept(rows) : rows;

    /// <summary>The rows of a subplan several nodes read: computed once, by a stage of its own (a sort's or an aggregation's, when that is the last of it), and read by each.</summary>
    private Bound? Shared(int id, LogicalPlan input)
    {
        if (_shared.TryGetValue(id, out var known))
        {
            if (known is not var (first, columns)) return null;
            Draft another = new(_unsupported) { Reads = first.Draft.Reads };
            Dictionary<int, int> now = [];
            foreach (SourceColumn column in columns)
            {
                int register = another.Expressions.Column(first.Expressions, column.Register);
                another.Columns.Add(column with { Register = another.Expressions.Held(register) });
                now.Add(first.Expressions.Named(column.Register), register);
            }
            return new(another, first.Scope.With(now));
        }
        Bound? rows = Node(input);
        if (rows is { Draft.IsUntouched: false }) rows = Kept(rows);
        if (rows is not null) rows.Draft.OwnsWindows = false; // others will read what it does
        _shared.Add(id, rows is null ? null : (rows, [.. rows.Draft.Columns]));
        return rows;
    }

    /// <summary>The rows of several plans side by side, the first ones, the second ones and so on, the shorter filled up with nulls: joined by their numbers, all of both sides.</summary>
    private static LogicalPlan BesideEachOther(LogicalPlan[] inputs)
    {
        LogicalPlan all = inputs[0];
        foreach (LogicalPlan next in inputs.AsSpan(1))
        {
            // (No column of a plan's has such a name.)
            const string Left = "\0left row", Right = "\0right row";
            LogicalPlan pairs = LogicalPlan.NewJoin(
                LogicalPlan.NewWithRowIndex(all, Left, null), LogicalPlan.NewWithRowIndex(next, Right, null),
                ListModule.OfArray([ScalarExpr.NewColumn(Left)]), ListModule.OfArray([ScalarExpr.NewColumn(Right)]), JoinKind.Full, null, JoinKeyCoalescing.Default, false, true);
            all = LogicalPlan.NewProject(pairs, ListModule.OfSeq(SchemaInference.inferPlanSchema(all).Fields.Concat(SchemaInference.inferPlanSchema(next).Fields).Select(static f => Tuple.Create(f.Name, ScalarExpr.NewColumn(f.Name)))));
        }
        return all;
    }

    /// <summary>What a union puts behind one another, in order: of unions beneath it, which have its types, their own (a chain of them is one union of many, not each of them another stage's input).
    /// Where each row is given <paramref name="once"/> in the end, no part need see to that itself.</summary>
    private static List<LogicalPlan> PartsOf(LogicalPlan.Union union, LogicalSchema schema, bool once)
    {
        List<LogicalPlan> parts = [];
        Stack<LogicalPlan> left = new([union.right, union.left]);
        while (left.TryPop(out LogicalPlan? part))
        {
            if (once && part is LogicalPlan.Distinct { subset: null, keep.IsFirst: true } or LogicalPlan.Distinct { subset: null, keep.IsAny: true }) left.Push(((LogicalPlan.Distinct)part).input);
            else if (part is LogicalPlan.Union inner && (inner.isAll || once) && IrOps.InferSchema(part) is var own && own.Fields.Zip(schema.Fields).All(static f => f.First.Name == f.Second.Name && f.First.DataType.Equals(f.Second.DataType)))
            {
                left.Push(inner.right);
                left.Push(inner.left);
            }
            else parts.Add(part);
        }
        return parts;
    }

    private Bound? Union(LogicalPlan.Union union, bool once)
    {
        LogicalSchema schema = IrOps.InferSchema(union);
        Bound?[] parts = [.. PartsOf(union, schema, once).Select(Node)];
        return parts.Contains(null) ? null : Union([.. parts.Select(p => ToGoOn(p!))], schema);
    }

    // The rows of all parts, the first one's before the next one's: by the names of the first.
    private Bound Union(Bound[] parts, LogicalSchema schema)
    {
        Draft all = new(_unsupported) { Inputs = [.. parts.Select(static p => p.Draft)] };
        List<(string, int, string?)> columns = [];
        List<int>[] given = [.. parts.Select(static _ => (List<int>)[])];
        foreach (var (i, field) in schema.Fields.Index())
        {
            // By name, but for single columns, whose names say nothing.
            string[] names = [.. parts.Select((p, at) => at == 0 ? p.Scope.Columns[i].Name : p.Scope.Columns.Count == 1 ? p.Scope.Columns[0].Name : field.Name)];
            (ExpressionBinder Of, int Register)[] registers = [.. parts.Select((p, at) => (p.Expressions, As(p, names[at], field.DataType)))];
            if (System.Array.FindIndex(registers, static r => r.Register == ExpressionBinder.None) >= 0)
            {
                columns.Add((field.Name, ExpressionBinder.None, parts[0].Scope.Columns[i].WhyNot ?? parts.Select((p, at) => at == 0 ? null : p.Scope.WhyNot(names[at])).FirstOrDefault(static why => why is not null)));
                continue;
            }
            IArrowType type = ValueTypes.ValueType(LogicalTypes.tryArrow(field.DataType).Value);
            // Decimals that every side holds in 64 bits go on so.
            if (type is Decimal128Type { Precision: <= 18 } wide && registers.All(r => r.Of.TypeOf(r.Of.Held(r.Register)) is Decimal64Type own && own.Scale == wide.Scale))
            {
                type = new Decimal64Type(wide.Precision, wide.Scale);
                registers = [.. registers.Select(static r => (r.Of, r.Of.Held(r.Register)))];
            }
            for (int p = 0; p < parts.Length; p++) given[p].Add(registers[p].Register);
            // Every side's digits: as many as any has.
            columns.Add((field.Name, all.Read(all.Expressions.Column(registers, type)), null));
        }
        for (int p = 0; p < parts.Length; p++) parts[p].Draft.Given = [.. given[p]];
        return new(all, new(columns));

        int As(Bound side, string name, LogicalType type)
        {
            int register = side.Scope.Find(name);
            if (register == ExpressionBinder.None || LogicalTypes.tryArrow(type) is not { Value: var wanted }) return register;
            IArrowType has = side.Expressions.TypeOf(register);
            if (ValueTypes.Same(ValueTypes.AsViews(has), ValueTypes.AsViews(ValueTypes.ValueType(wanted)))) return register;
            // A strict cast between integers, or between decimals, fails for a value it would change; others are not to be trusted.
            bool checks = has is IntegerType && wanted is IntegerType || has is Decimal128Type && wanted is Decimal128Type;
            if (!checks && has is not NullType && !ExpressionBinder.Holds(wanted, has) && !FilterShapes.castKeepsValuesOf(LogicalType.NewArrow(has), type))
            {
                _unsupported.Add($"Union: column '{name}' of {has.Name} beside one of {wanted.Name}");
                return ExpressionBinder.None;
            }
            return side.Expressions.Bind(ScalarExpr.NewCast(ScalarExpr.NewColumn(name), type, true), side.Scope, "Union");
        }
    }

    private static Bound Limited(Bound rows, long offset, long count)
    {
        LimitStep step = new(offset, count, rows.Draft.Limits.Count);
        rows.Expressions.Steps.Add(step);
        rows.Draft.Limits.Add(step.Start);
        return rows;
    }

    /// <summary>
    /// A row for each item of the lists of a column, the item in the column's place and the row's other columns beside it: the pipeline
    /// ends in the lists, and the next one takes the rows, in the order of the rows and of the items.
    /// </summary>
    private Bound? Explode(LogicalPlan.Explode explode, Bound input, bool ofCounts = false)
    {
        if (explode.columns.Length != 1)
        {
            _unsupported.Add($"Explode: of {explode.columns.Length} columns at once");
            return null;
        }
        input = ToGoOn(input);
        string name = explode.columns.Head;
        int lists = input.Scope.Find(name);
        IArrowType? item = lists == ExpressionBinder.None ? null : input.Expressions.TypeOf(lists) switch
        {
            Int64Type or NullType when ofCounts => Int64Type.Default,
            NullType none => none,
            var type => ExpressionBinder.ItemOf(type),
        };
        if (item is null)
        {
            // (A column that is there without a register was refused where it was made: that is noted.)
            if (lists != ExpressionBinder.None) _unsupported.Add($"Explode: column '{name}' of {input.Expressions.TypeOf(lists).Name} values, which are no lists");
            else if (input.Scope.WhyNot(name) is { } why) _unsupported.Add($"Explode: {why}");
            return null;
        }
        Bound others = input with { Scope = new([.. input.Scope.Columns.Where(c => c.Name != name)]) };
        input.Draft.Given = Carried(others);
        input.Draft.Many = new ExplodeEnd(lists, explode.emptyAsNull, explode.keepNulls, Items: true, ofCounts);
        Draft exploded = new(_unsupported) { Inputs = [input.Draft] };
        Bound carried = Moved(others, exploded);
        int items = exploded.Read(exploded.Expressions.Column(name, item));
        Queue<(string Name, int Register, string? WhyNot)> rest = new(carried.Scope.Columns);
        return new(exploded, new([.. input.Scope.Columns.Select(c => c.Name == name ? (name, items, null) : rest.Dequeue())]));
    }

    /// <summary>
    /// Each row once for every cell of a column, with the columns of the index and, behind them, those cells: the pipeline ends there, and the
    /// next one takes the rows, in the order of the rows and of the cells.
    /// </summary>
    private Bound? Unpivot(LogicalPlan.Unpivot unpivot, Bound input)
    {
        input = ToGoOn(input);
        int refused = _unsupported.Count;
        List<(string Name, IArrowType Type, UnpivotCells Cells)> made = [];
        foreach (var (name, values) in unpivot.cells)
        {
            int[] cells = [.. values.Select(value => BindOrNone(input, value, "Unpivot"))];
            if (cells.Contains(ExpressionBinder.None)) continue; // noted
            if (input.Expressions.BroughtTogether(cells, "Unpivot") is not { } type) Note($"Unpivot: the column '{name}' of values of {string.Join(", ", cells.Select(c => input.Expressions.TypeOf(c).Name).Distinct())}");
            else made.Add((name, type, new(cells, StorageTypes.InBlocks(type))));
        }
        Bound others = input with { Scope = new([.. unpivot.index.Select(name => (name, input.Scope.Find(name), input.Scope.WhyNot(name)))]) };
        foreach (var (name, register, why) in others.Scope.Columns)
        {
            if (register == ExpressionBinder.None) Note($"Unpivot: {why ?? $"there is no column '{name}'"}");
        }
        if (_unsupported.Count > refused || made.Count < unpivot.cells.Length) return null;
        input.Draft.Given = Carried(others);
        input.Draft.Many = new UnpivotEnd(unpivot.cells.Head.Item2.Length, [.. made.Select(static m => m.Cells)]);
        Draft many = new(_unsupported) { Inputs = [input.Draft] };
        Bound carried = Moved(others, many);
        return new(many, new([.. carried.Scope.Columns, .. made.Select(m => (m.Name, many.Read(many.Expressions.Column(m.Name, m.Type)), (string?)null))]));
    }

    /// <summary>One row of each group of rows equal in <paramref name="subset"/> (null: in every column).</summary>
    private Bound? Distinct(Bound rows, string[]? subset, DistinctKeep keep, bool inOrder)
    {
        if (keep.IsNone || keep.IsLast)
        {
            _unsupported.Add($"Distinct: keeping {(keep.IsNone ? "none" : "the last")} of equal rows");
            return null;
        }
        // Rows without columns are all equal.
        if (subset is null && rows.Scope.Columns.Count == 0) return Limited(rows, 0, 1);
        if (subset is [])
        {
            _unsupported.Add("Distinct: of no columns");
            return null;
        }
        List<GroupKey> keys = [];
        foreach (string name in subset ?? [.. rows.Scope.Columns.Select(static c => c.Name)])
        {
            int register = rows.Scope.Find(name);
            if (register != ExpressionBinder.None)
            {
                register = rows.Expressions.Held(register);
                if (rows.Expressions.CanBeKey(register, "Distinct")) keys.Add(new(register, rows.Expressions.TypeOf(register), rows.Expressions.StorageOf(register)));
            }
            else if (rows.Scope.WhyNot(name) is { } why) _unsupported.Add($"Distinct: {why}");
        }
        if (keys.Count == 0) return null; // noted
        // The rows are grouped, by all threads. What equal rows may differ in is that of the first one: the other columns, and floating keys, for 0.0 is -0.0 and a NaN any other
        // (a grouping gives those as they are compared).
        GroupKey[] groups = [.. keys.DistinctBy(static k => k.Register)];
        ExpressionBinder before = rows.Expressions;
        int[] same = [.. groups.Where(static k => k.Type is not (HalfFloatType or FloatType or DoubleType)).Select(static k => k.Register)];
        int[] others = [.. Carried(rows).Except(same)];
        Draft after = Follow(rows.Draft, new AggregateSink(groups, [.. others.Select(before.FirstOf)], inOrder));
        // The keys, then the values of the first rows: as the groups have them.
        int[] ofKeys = [.. groups.Select(k => after.Read(after.Expressions.Column(before, k.Register)))], ofFirst = [.. others.Select(r => after.Read(after.Expressions.Column(before, r)))];
        Dictionary<int, int> now = [];
        foreach (var (key, register) in groups.Zip(ofKeys)) now[before.Named(key.Register)] = register;
        foreach (var (register, first) in others.Zip(ofFirst)) now[before.Named(register)] = first;
        return new(after, new([.. rows.Scope.Columns.Select(c => (c.Name, c.Register == ExpressionBinder.None ? c.Register : now[c.Register], c.WhyNot))]));
    }

    // (`firstOf`: only the first row of those equal in these columns will be looked at.)
    private Bound Sort(SortOrder[] orderings, Bound input, string[]? firstOf = null)
    {
        if (orderings.Length == 0) return input;
        var (rows, values) = Windowed(input, [.. orderings.Select(static o => o.Expr)], "Sort");
        List<(KeptColumn, SortKey)> keys = [];
        (int Register, SortKey Order)? leading = null; // the first key that tells rows equal in those columns apart
        foreach (var (order, value) in orderings.Zip(values))
        {
            // (A value that is null was refused already.)
            if (value is not null && rows.Expressions.BindKey(value, rows.Scope, "Sort") is var key and not ExpressionBinder.None)
            {
                key = rows.Expressions.KeyOf(key, value, rows.Scope, "Sort", typed: false);
                keys.Add((ColumnOf(rows, key), new(order.Descending, !order.NullsLast)));
                if (!(order.Expr is ScalarExpr.Column { name: var ordered } && firstOf?.Contains(ordered) == true)) leading ??= (key, keys[^1].Item2);
            }
        }
        input = Without(rows, input.Scope.Columns.Count);
        if (firstOf is not null && firstOf.Select(input.Scope.Find).ToArray() is var equal && !equal.Contains(ExpressionBinder.None) && equal.All(k => input.Expressions.CanBeKey(k, "Distinct"))
            && (leading is not var (lead, _) || LeadingStep.Takes(input.Expressions.TypeOf(lead))))
            input.Expressions.Steps.Add(new LeadingStep([.. equal.Select(k => ColumnOf(input, input.Expressions.Held(k)))], leading, 1));
        return Behind(input, new SortSink(Columns(input), [.. keys]));
    }

    /// <summary>What is left to do of a filter once the source of <paramref name="rows"/> took the parts it applies itself; null: nothing.</summary>
    private static ScalarExpr? LeftBySource(Bound rows, ScalarExpr predicate)
    {
        Draft draft = rows.Draft;
        // Which rows a limit takes, and how they are numbered, depends on those before them.
        if (draft.Source is not { } source || draft.Limits.Count > 0 || draft.Columns.Any(static c => c.Ordinal == SourceColumn.RowNumber)) return predicate;
        ScalarExpr? left = null;
        foreach (ScalarExpr part in FilterShapes.conjuncts(predicate))
        {
            if (OverSource(part) is { } own && source.Filters(own)) draft.Filter = And(draft.Filter, own);
            else left = And(left, part);
        }
        return left;

        static ScalarExpr And(ScalarExpr? some, ScalarExpr more) => some is null ? more : ScalarExpr.NewBinary(BinaryOp.And, some, more);

        // The same over the source's columns; null where it reads something computed.
        ScalarExpr? OverSource(ScalarExpr part)
        {
            Dictionary<string, ScalarExpr> names = [];
            foreach (string name in ScalarExprOps.collectColumns(part))
            {
                int register = rows.Scope.Find(name);
                if (register == ExpressionBinder.None || draft.Columns.Find(c => c.Register == draft.Expressions.Held(register)) is not { } column) return null;
                names.Add(name, ScalarExpr.NewColumn(column.Name));
            }
            return ScalarExprOps.substitute(FuncConvert.FromFunc<string, FSharpOption<ScalarExpr>>(name => names[name]), part);
        }
    }

    private Bound? Scan(LogicalPlanSource slot, LogicalSchema schema)
    {
        if (slot is not LogicalPlanSource.Slot { index: var index } || (uint)index >= (uint)_sources.Count)
        {
            _unsupported.Add("Scan: a source that is not one of the query's");
            return null;
        }
        if ((_sources[index] is SourceBinding.Table { source: SeriesSource series } ? new SeriesBatchSource(series) : (_sources[index] as SourceBinding.Table)?.source) is not IBatchSource source)
        {
            _unsupported.Add($"Scan: {(_sources[index] is SourceBinding.Table { source: var other } ? $"the source '{other.Name}'" : "an in-memory collection")} (it gives no Arrow batches)");
            return null;
        }
        Draft draft = new(_unsupported) { Source = source, Slot = index, FromEnd = _fromEnd };
        _scans.Add(draft);
        Dictionary<string, int> ordinals = source.Schema.Fields.Select(static (f, i) => (f.Name, i)).ToDictionary();
        return new(draft, new([.. schema.Fields.Select(f => !ordinals.ContainsKey(f.Name)
            ? (f.Name, ExpressionBinder.None, $"Scan: the source '{source.Name}' has no column '{f.Name}'")
            : Column(f, "Scan", (name, type) =>
        {
            int ordinal = ordinals[name];
            // (In 64 bits where the source can and someone asks for them so: Pipeline.Widened.)
            if (type is Decimal128Type { Precision: <= 18 } wide && source is INarrowDecimals narrow && narrow.GivesNarrow(ordinal)) type = new Decimal64Type(wide.Precision, wide.Scale);
            int register = draft.Expressions.Column(name, type);
            draft.Columns.Add(new(ordinal, name, type, draft.Expressions.Held(register)));
            return register;
        }))]));
    }

    // (Decimals of 32 and 64 bits a source gives in 128.)
    private static (string, int, string?) Column(LogicalField field, string node, Func<string, IArrowType, int> register) =>
        field.DataType is LogicalType.Arrow { arrowType: var type } && StorageTypes.Carried(type) is not null && ReferenceEquals(ArrowTypes.WithWideDecimals(type), type)
            ? (field.Name, register(field.Name, ValueTypes.ValueType(type)), null)
            : (field.Name, ExpressionBinder.None, $"{node} column '{field.Name}' of type {field.DataType.Display}");

    // The nodes the engine does not run, named without their text (a union's own text fails under Native AOT).
    private static string Name(LogicalPlan plan) => plan switch
    {
        LogicalPlan.Lateral => "Lateral",
        _ => "An unknown node",
    };
}
