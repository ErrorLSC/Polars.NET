using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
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
        public ExpressionBinder Expressions { get; } = new(unsupported);

        public List<SourceColumn> Columns { get; } = [];

        public List<(long Skip, long Take)> Limits { get; } = [];

        /// <summary>Where its rows come from, if from a source.</summary>
        public IBatchSource? Source { get; init; }

        /// <summary>What the source filters its rows by itself.</summary>
        public ScalarExpr? Filter { get; set; }

        /// <summary>The slot of that source.</summary>
        public int Slot { get; init; } = -1;

        /// <summary>Whether the plan leans on the order the source says its rows come in: known once every join is bound.</summary>
        public bool InOrder { get; set; }

        /// <summary>The join whose rows it reads, where that merges two inputs; they enter the stage here.</summary>
        public MergeDraft? Merge { get; init; }

        /// <summary>The grouping whose groups it reads, where that is done as its rows come; they enter the stage here.</summary>
        public GroupDraft? Grouped { get; init; }

        /// <summary>The last pipeline of the stage whose rows it reads, if it reads one's.</summary>
        public Draft? Reads { get; init; }

        /// <summary>Whether that stage is of windows, and no one else reads it.</summary>
        public bool OwnsWindows { get; set; }

        /// <summary>The pipelines whose rows it takes, one after another (none: rows enter the stage at it).</summary>
        public Draft[] Inputs { get; init; } = [];

        /// <summary>When another takes its rows: the registers it reads as its columns.</summary>
        public int[] Given { get; set; } = [];

        /// <summary>Which rows of the stage it reads, where that is a join's build side.</summary>
        public BuildRows Part { get; init; }

        /// <summary>The join it ends in, if it does: the end of the build side's stage, and the rest of it but for the numbers known later.</summary>
        public (Draft Build, JoinProbe Join)? Probe { get; set; }

        /// <summary>The lists it ends in, if it does: the next pipeline takes a row for each item.</summary>
        public ExplodeEnd? Explode { get; set; }

        /// <summary>Its steps that keep rows by a join, with the end of the build side's stage.</summary>
        public List<(JoinStep Step, Draft Build)> Kept { get; } = [];

        /// <summary>How many joins it probes.</summary>
        public int Joins { get; set; }

        /// <summary>What gathers its rows, where a stage ends; null for the last one, and where another takes them.</summary>
        public StageSink? Sink { get; set; }

        /// <summary>Whether it gives the rows of a stage as they are.</summary>
        public bool IsUntouched => Reads is not null && Expressions.Steps.Count == 0;

        /// <summary>A register for the next column of what it reads.</summary>
        public int Read(int register)
        {
            Columns.Add(new(Columns.Count, "", Expressions.TypeOf(register), register));
            return register;
        }

        /// <summary>Its pipeline when its rows are given as the registers <paramref name="output"/>.</summary>
        /// <param name="output">The registers.</param>
        /// <param name="reads">The stage it reads, by number, or -1.</param>
        /// <param name="probe">The join it ends in.</param>
        /// <param name="explode">The lists it ends in.</param>
        public Pipeline Pipeline(int[] output, int reads, JoinProbe? probe, ExplodeEnd? explode) => Execution.Pipeline.Pruned(new(Source, reads, Inputs.Length == 0, -1, [.. Columns], [.. Expressions.Steps], output,
            [.. Expressions.Literals], Expressions.Registers, Expressions.Predicates, [.. Limits], Joins, Part, probe) { Filter = Filter, InOrder = InOrder, Explode = explode }, Expressions.StorageOf, Sink is not null);
    }

    /// <summary>The rows of a plan node: the pipeline that gives them, and their columns there.</summary>
    private sealed record Bound(Draft Draft, Scope Scope)
    {
        public ExpressionBinder Expressions => Draft.Expressions;
    }

    private readonly IReadOnlyList<SourceBinding> _sources;
    private readonly List<string> _unsupported = [];
    private readonly Dictionary<int, int> _uses = []; // of each Shared subplan, by id
    private readonly Dictionary<int, (Bound Rows, SourceColumn[] Columns)?> _shared = []; // those bound: as the first of its readers has them (null: not supported)

    private readonly RowEstimates _estimates;
    private readonly JoinSide? _build;
    private readonly HashSet<int> _inOrder; // the slots of the sources whose said order the plan leans on: the caller's, and those of the joins that merge, the groupings done as the rows come and the sorts left out
    private readonly List<Draft> _scans = [];
    private readonly RowOrders _orders;
    private readonly bool _merge, _group;
    private int _merged, _grouped;
    private readonly Dictionary<LogicalPlan, int> _sharedInputs = new(ReferenceEqualityComparer.Instance); // the nodes that are the input of a Shared subplan, with its id
    private readonly HashSet<LogicalPlan> _leftOut = new(ReferenceEqualityComparer.Instance); // the sorts of rows that come in their order as it is

    private PlanBinder(IReadOnlyList<SourceBinding> sources, JoinSide? build, IReadOnlyCollection<int> inOrder, bool merge, bool group) =>
        (_sources, _estimates, _orders, _build, _inOrder, _merge, _group) = (sources, new([.. sources]), new([.. sources]), build, [.. inOrder], merge, group);

    /// <summary>
    /// A grouping bound to be done as its rows come: the end of the pipelines that give them, what its groups are made of, and the
    /// registers of its keys there in the order the rows are known to come sorted by them, with the names of those columns, how each is
    /// sorted, and the table that says so where the rows are checked to come so.
    /// </summary>
    private sealed record GroupDraft(Draft Input, AggregateSink Sink, int[] Keys, string[] Names, SortKey[] Order, string? Checks);

    /// <summary>
    /// A join bound as a merge of its inputs: the ends of the two sides, what each gives the pipeline that reads the join (its columns,
    /// the left one's first), the registers of the keys in the order merged by, and for each side whose rows are checked to come so the table that says it.
    /// </summary>
    private sealed record MergeDraft(Draft Left, Draft Right, int[] LeftGiven, int[] RightGiven, int[] LeftKeys, int[] RightKeys, (string Left, string Right)[] Names, SortKey[] Order, MergeKind Kind, bool NullsEqual, string? ChecksLeft, string? ChecksRight);

    /// <summary>The stages of <paramref name="plan"/> and its columns, no join merging its inputs, no grouping done as its rows come and no sort left out.</summary>
    /// <inheritdoc cref="Bind(LogicalPlan, IReadOnlyList{SourceBinding}, JoinSide?, IReadOnlyCollection{int}?, bool, bool, out int[], out int, out int)"/>
    public static (Stage[] Stages, Schema Schema) Bind(LogicalPlan plan, IReadOnlyList<SourceBinding> sources, JoinSide? build = null, IReadOnlyCollection<int>? inOrder = null) =>
        Bind(plan, sources, build, inOrder, merge: false, group: false, out _, out _, out _);

    /// <param name="plan">The plan.</param>
    /// <param name="sources">The sources its scans read, by slot.</param>
    /// <param name="build">The side every join builds, to try both; null: the one estimated smaller.</param>
    /// <param name="inOrder">The slots of the sources whose said order the plan leans on (the optimizer left a Sort out for it): they are read with it checked.</param>
    /// <param name="merge">Whether joins of inputs in the order of their keys merge them (<see cref="EngineOptions.Merge"/>, unless refused): every one that can, whatever the rows of its sides; no estimate is asked.</param>
    /// <param name="group">Whether groupings of rows that come group after group are done as the rows come (<see cref="EngineOptions.Group"/>, unless refused): every one that can be.</param>
    /// <param name="leaned">The slots of the sources read in the order they say: the caller's, and those the merged joins, the groupings done as their rows come and the sorts left out lean on.</param>
    /// <param name="merged">How many joins merge.</param>
    /// <param name="grouped">How many groupings are done as their rows come.</param>
    /// <exception cref="UnsupportedPlanException">Parts of the plan the engine does not run, all of them named.</exception>
    /// <exception cref="ArgumentException">A source to be read in the order it says is none of the plan's, or says no order.</exception>
    public static (Stage[] Stages, Schema Schema) Bind(LogicalPlan plan, IReadOnlyList<SourceBinding> sources, JoinSide? build, IReadOnlyCollection<int>? inOrder, bool merge, bool group, out int[] leaned, out int merged, out int grouped)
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
        PlanBinder binder = new(sources, build, inOrder, merge, group);
        binder.CountShared(plan);
        Bound? result = binder.Node(plan);
        foreach (var (name, _, why) in result?.Scope.Columns ?? [])
        {
            if (why is not null) binder._unsupported.Add($"Result: {why}");
        }
        if (binder._unsupported.Count > 0 || result is null) throw new UnsupportedPlanException(binder._unsupported);
        foreach (Draft scan in binder._scans) scan.InOrder = binder._inOrder.Contains(scan.Slot);
        (leaned, merged, grouped) = ([.. binder._inOrder.Order()], binder._merged, binder._grouped);
        Stage[] stages = binder.Stages(result.Draft, [.. result.Scope.Columns.Select(static c => c.Register)]);
        return (stages, new Schema([.. result.Scope.Columns.Select(c => new Field(c.Name, ResultType(result.Expressions.TypeOf(c.Register)), true))], null));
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
        List<Draft> drafts = [];
        HashSet<Draft> seen = [];
        Visit(last);
        Draft[] ends = [.. drafts.Where(d => d.Sink is not null || d == last)];
        // From the last back: each computes what those behind it read.
        Dictionary<Draft, HashSet<int>> read = ends.ToDictionary(static d => d, static _ => (HashSet<int>)[]);
        Dictionary<Draft, StageSink?> sinks = [];
        Dictionary<Draft, Pipeline> pipelines = [];
        Dictionary<Draft, Draft> next = [];
        foreach (Draft draft in Enumerable.Reverse(drafts))
        {
            int[] output;
            JoinProbe? probe = null;
            ExplodeEnd? explode = null;
            if (next.TryGetValue(draft, out Draft? taker))
            {
                // A join's build side gives the columns behind its own.
                int[] taken = [.. pipelines[taker].Columns.Select(static c => c.Ordinal)];
                output = [.. taken.Where(o => o < draft.Given.Length).Select(o => draft.Given[o])];
                if (draft.Probe is var (build, join))
                {
                    int[] built = join.Joins ? [.. taken.Where(o => o >= draft.Given.Length).Select(o => o - draft.Given.Length)] : [];
                    read[build].UnionWith(built);
                    probe = join with { Table = ends.IndexOf(build), Built = built };
                }
                // The item of each row comes behind the row's columns, where it is read.
                if (draft.Explode is { } exploded) explode = exploded with { Items = taken.Contains(draft.Given.Length) };
            }
            else
            {
                sinks[draft] = draft.Sink?.Pruned(read[draft]);
                output = sinks[draft]?.Inputs ?? result;
            }
            foreach (var (step, build) in draft.Kept) step.Table = ends.IndexOf(build);
            Pipeline pipeline = draft.Pipeline(output, draft.Reads is null ? -1 : ends.IndexOf(draft.Reads), probe, explode);
            if (draft.Merge is { } merge) pipeline = pipeline with { Entry = Merged(merge, pipeline) };
            if (draft.Grouped is { } grouped) pipeline = pipeline with { Entry = Grouped(grouped, pipeline) };
            if (draft.Reads is not null) read[draft.Reads].UnionWith(pipeline.Columns.Select(static c => c.Ordinal).Where(static o => o != SourceColumn.RowNumber));
            foreach (Draft input in draft.Inputs) next.Add(input, draft);
            pipelines.Add(draft, pipeline);
        }
        return [.. ends.Select(StageOf)];

        Stage StageOf(Draft end)
        {
            Draft[] own = [.. drafts.Where(d => End(d) == end)];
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
            int[] taken = [.. reader.Columns.Select(static c => c.Ordinal)];
            // (The numbers of the join's rows, where the reader numbers them, are no column of a side.)
            int[] left = [.. taken.Where(o => o != SourceColumn.RowNumber && o < ofLeft).Select(o => merge.LeftGiven[o]).Concat(merge.LeftKeys).Distinct()];
            int[] right = [.. taken.Where(o => o >= ofLeft).Select(o => merge.RightGiven[o - ofLeft]).Concat(merge.RightKeys).Distinct()];
            return new(Stages(merge.Left, left), SchemaOf(merge.Left, left), Stages(merge.Right, right), SchemaOf(merge.Right, right),
                [.. merge.LeftKeys.Select(k => left.IndexOf(k))], [.. merge.RightKeys.Select(k => right.IndexOf(k))], merge.Names, merge.Order, merge.Kind, merge.NullsEqual,
                [.. taken.Select(o => o == SourceColumn.RowNumber ? (false, -1) : o < ofLeft ? (false, left.IndexOf(merge.LeftGiven[o])) : (true, right.IndexOf(merge.RightGiven[o - ofLeft])))], merge.ChecksLeft, merge.ChecksRight);
        }

        // The input of a grouping done as its rows come, as stages of its own that give what the groups are made of: the keys, and the
        // values of the aggregates the reader reads.
        GroupedInput Grouped(GroupDraft group, Pipeline reader)
        {
            int[] taken = [.. reader.Columns.Select(static c => c.Ordinal)];
            AggregateSink sink = (AggregateSink)group.Sink.Pruned(taken.Where(static o => o != SourceColumn.RowNumber).ToHashSet());
            int[] inputs = sink.Inputs;
            return new(Stages(group.Input, inputs), SchemaOf(group.Input, inputs), sink, taken, [.. group.Keys.Select(k => inputs.IndexOf(k))], group.Names, group.Order, group.Checks);
        }

        static Schema SchemaOf(Draft side, int[] registers) => new([.. registers.Select((r, i) => new Field($"c{i}", ResultType(side.Expressions.TypeOf(r)), true))], null);

        void Visit(Draft draft)
        {
            if (!seen.Add(draft)) return;
            if (draft.Reads is not null) Visit(draft.Reads);
            foreach (Draft input in draft.Inputs) Visit(input);
            if (draft.Probe is var (probed, _)) Visit(probed);
            foreach (var (_, build) in draft.Kept) Visit(build);
            drafts.Add(draft);
        }
    }

    // Strings and binaries come out as views, whatever layout the source had.
    internal static IArrowType ResultType(IArrowType type) => type switch
    {
        StringType => StringViewType.Default,
        BinaryType => BinaryViewType.Default,
        _ => type,
    };

    /// <summary>The rows of a node, its steps added after its input's; null below a node that is not supported.</summary>
    private Bound? Node(LogicalPlan plan)
    {
        switch (plan)
        {
            case LogicalPlan.Scan scan:
                return Scan(scan.source, scan.schema);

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
                    if (taken[0] is { } over && all.Expressions.BindPredicate(over, all.Scope, "Filter") is { } kept)
                    {
                        AskForLeading(all, over);
                        all.Expressions.Steps.Add(new FilterStep(kept));
                    }
                    return Without(all, input.Scope.Columns.Count);
                }
                if (LeftBySource(input, filter.predicate) is not { } left) return input;
                if (input.Expressions.BindPredicate(left, input.Scope, "Filter") is { } predicate)
                {
                    AskForLeading(input, left);
                    input.Expressions.Steps.Add(new FilterStep(predicate));
                }
                return input;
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

            case LogicalPlan.Distinct distinct:
                return Node(distinct.input) is { } repeated ? Distinct(repeated, distinct.subset is null ? null : [.. distinct.subset.Value], distinct.keep, distinct.maintainOrder) : null;

            case LogicalPlan.Union union:
            {
                var (left, right) = (Node(union.left), Node(union.right));
                if (left is null || right is null) return null;
                Bound both = Union(left, right, IrOps.InferSchema(plan));
                return union.isAll ? both : Distinct(both, null, DistinctKeep.First, inOrder: true);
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

            case LogicalPlan.Explode explode:
                return Node(explode.input) is { } lists ? Explode(explode, lists) : null;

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

            case LogicalPlan.Limit limit:
            {
                if (Node(limit.input) is not { } input) return null;
                // Of no rows, nothing beneath needs to run.
                if (limit.count == 0) return Moved(input, new Draft(_unsupported), read: false);
                if (limit.offset < 0)
                {
                    _unsupported.Add("Limit: counted from the end");
                    return null;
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
            {
                var (left, right) = (Node(join.left), Node(join.right));
                return left is null || right is null ? null : Join(join, left, right);
            }

            default:
                // What is beneath it is looked at too, for its own parts.
                foreach (LogicalPlan input in LogicalPlanOps.getInputs(plan)) _ = Node(input);
                _unsupported.Add($"{Name(plan)}: the operator");
                return null;
        }
    }

    // An expression that is null was refused already.
    private static int BindOrNone(Bound rows, ScalarExpr? e, string node) => e is null ? ExpressionBinder.None : rows.Expressions.Bind(e, rows.Scope, node);

    /// <summary>Whether an expression has a value of its own for each row: it reads a column, or a function of the rows' order, outside of every aggregate.</summary>
    private static bool ReadsRow(ScalarExpr e) => e is ScalarExpr.Column or ScalarExpr.Window || e is ScalarExpr.Function { func: { IsNUnique: false } f } && ScalarExprOps.isFrameFunction(f)
        || e is not (ScalarExpr.Aggregation or ScalarExpr.Function { func.IsNUnique: true }) && ScalarExprOps.children(e).Any(ReadsRow);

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
            now.Add(register, read ? to.Read(moved) : moved);
        }
        return new(to, new([.. rows.Scope.Columns.Select(c => c with { Register = now.GetValueOrDefault(c.Register, ExpressionBinder.None) })]));
    }

    /// <summary>The registers of the columns, each once.</summary>
    private static int[] Carried(Bound rows) => [.. rows.Scope.Columns.Where(static c => c.Register != ExpressionBinder.None).Select(static c => c.Register).Distinct()];

    private static KeptColumn ColumnOf(Bound rows, int register) => new(register, ResultType(rows.Expressions.TypeOf(register)));

    /// <summary>The rows gathered in order, to be read again or numbered.</summary>
    private Bound Kept(Bound rows) => Moved(rows, Follow(rows.Draft, new KeepSink([.. Carried(rows).Select(r => ColumnOf(rows, r))])));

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
                another.Columns.Add(column with { Register = register });
                now.Add(column.Register, register);
            }
            return new(another, new([.. first.Scope.Columns.Select(c => c with { Register = now.GetValueOrDefault(c.Register, ExpressionBinder.None) })]));
        }
        Bound? rows = Node(input);
        if (rows is { Draft.IsUntouched: false }) rows = Kept(rows);
        if (rows is not null) rows.Draft.OwnsWindows = false; // others will read what it does
        _shared.Add(id, rows is null ? null : (rows, [.. rows.Draft.Columns]));
        return rows;
    }

    /// <summary>The rows of <paramref name="left"/>, then those of <paramref name="right"/>, as columns of <paramref name="schema"/>.</summary>
    private Bound Union(Bound left, Bound right, LogicalSchema schema)
    {
        Draft both = new(_unsupported) { Inputs = [left.Draft, right.Draft] };
        List<(string, int, string?)> columns = [];
        List<int> ofLeft = [], ofRight = [];
        foreach (var (field, i) in schema.Fields.Select(static (f, i) => (f, i)))
        {
            // By name, but for single columns, whose names say nothing.
            string other = right.Scope.Columns.Count == 1 ? right.Scope.Columns[0].Name : field.Name;
            int l = As(left, left.Scope.Columns[i].Name, field.DataType), r = As(right, other, field.DataType);
            if (l == ExpressionBinder.None || r == ExpressionBinder.None)
            {
                string? why = left.Scope.Columns[i].WhyNot ?? right.Scope.WhyNot(other);
                columns.Add((field.Name, ExpressionBinder.None, why));
                continue;
            }
            (ofLeft, ofRight) = ([.. ofLeft, l], [.. ofRight, r]);
            // Both sides' digits: as many as either has.
            columns.Add((field.Name, both.Read(both.Expressions.Column(left.Expressions, l, right.Expressions, r, ValueTypes.ValueType(((LogicalType.Arrow)field.DataType).arrowType))), null));
        }
        (left.Draft.Given, right.Draft.Given) = ([.. ofLeft], [.. ofRight]);
        return new(both, new(columns));

        int As(Bound side, string name, LogicalType type)
        {
            int register = side.Scope.Find(name);
            if (register == ExpressionBinder.None || type is not LogicalType.Arrow { arrowType: var wanted }) return register;
            IArrowType has = side.Expressions.TypeOf(register);
            if (ValueTypes.Same(ResultType(has), ResultType(ValueTypes.ValueType(wanted)))) return register;
            // A strict cast between integers, or between decimals, fails for a value it would change; others are not to be trusted.
            bool checks = has is IntegerType && wanted is IntegerType || has is Decimal128Type && wanted is Decimal128Type;
            if (!checks && has is not NullType && !FilterShapes.castKeepsValuesOf(LogicalType.NewArrow(has), type))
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
    private Bound? Explode(LogicalPlan.Explode explode, Bound input)
    {
        if (explode.columns.Length != 1)
        {
            _unsupported.Add($"Explode: of {explode.columns.Length} columns at once");
            return null;
        }
        string name = explode.columns.Head;
        int lists = input.Scope.Find(name);
        IArrowType? item = lists == ExpressionBinder.None ? null : input.Expressions.TypeOf(lists) switch
        {
            ListType list => list.ValueDataType,
            LargeListType list => list.ValueDataType,
            NullType none => none,
            _ => null,
        };
        if (item is null)
        {
            _unsupported.Add(lists == ExpressionBinder.None ? $"Explode: {input.Scope.WhyNot(name) ?? $"no column '{name}'"}" : $"Explode: column '{name}' of {input.Expressions.TypeOf(lists).Name} values, which are no lists");
            return null;
        }
        Bound others = input with { Scope = new([.. input.Scope.Columns.Where(c => c.Name != name)]) };
        input.Draft.Given = Carried(others);
        input.Draft.Explode = new(lists, explode.emptyAsNull, explode.keepNulls, Items: true);
        Draft exploded = new(_unsupported) { Inputs = [input.Draft] };
        Bound carried = Moved(others, exploded);
        int items = exploded.Read(exploded.Expressions.Column(name, item));
        Queue<(string Name, int Register, string? WhyNot)> rest = new(carried.Scope.Columns);
        return new(exploded, new([.. input.Scope.Columns.Select(c => c.Name == name ? (name, items, null) : rest.Dequeue())]));
    }

    /// <summary>
    /// The rows of <paramref name="left"/> with those of <paramref name="right"/> that have their keys. One side ends a stage,
    /// which builds its table; the other one's pipeline probes it, and goes on into the next with the rows found. That
    /// side's rows stay in order, those of the other among the rows of a key. Rows of the built side that must come out
    /// without a match (or, of a semi join, with one) are read from it once every probe is done.
    /// </summary>
    private Bound? Join(LogicalPlan.Join join, Bound left, Bound right)
    {
        JoinKind kind = join.how;
        if (join.leftOn.IsEmpty && !kind.IsCross)
        {
            _unsupported.Add("Join: without keys");
            return null;
        }
        if (Keys() is not var (ofLeft, ofRight)) return null; // noted
        if (Merging(ofLeft, ofRight) is { } merging) return merging;
        if (ReadsLeftFirst(join))
        {
            // The left side, kept with a table of its keys, lets those right rows through that match; then it is the one to probe the few.
            Draft first = left.Draft;
            first.Sink = SinkOf(left, ofLeft, marks: false);
            JoinStep matching = new([.. ofRight], anti: false, right.Draft.Joins++);
            right.Expressions.Steps.Add(matching);
            right.Draft.Kept.Add((matching, first));
            left = Moved(left, new Draft(_unsupported) { Reads = first });
            (ofLeft, ofRight) = Keys()!.Value;
        }
        if (kind.IsCross)
        {
            // Every row has the one key.
            ScalarExpr one = ScalarExpr.NewLiteral(LiteralValue.NewInt32(1));
            (ofLeft, ofRight) = ([left.Expressions.BindKey(one, left.Scope, "Join")], [right.Expressions.BindKey(one, right.Scope, "Join")]);
        }

        bool onlyLeft = kind.IsSemi || kind.IsAnti, buildsLeft = BuildsLeft(join);
        var (build, probe, buildKeys, probeKeys) = buildsLeft ? (left, right, ofLeft, ofRight) : (right, left, ofRight, ofLeft);
        // The built side's rows that come after the probes.
        BuildRows after = kind.IsFull || buildsLeft && (kind.IsLeft || kind.IsAnti) ? BuildRows.Unmatched : buildsLeft && kind.IsSemi ? BuildRows.Matched : BuildRows.All;
        build.Draft.Sink = SinkOf(build, buildKeys, after != BuildRows.All);
        if (onlyLeft && !buildsLeft)
        {
            JoinStep step = new([.. probeKeys], kind.IsAnti, probe.Draft.Joins++);
            probe.Expressions.Steps.Add(step);
            probe.Draft.Kept.Add((step, build.Draft));
            return probe;
        }

        probe.Draft.Given = onlyLeft ? [] : Carried(probe);
        probe.Draft.Probe = (build.Draft, new(-1, [.. probeKeys], kind.IsFull || kind.IsLeft && !buildsLeft, [], probe.Draft.Joins++, after != BuildRows.All, !onlyLeft));
        Draft[] inputs = [probe.Draft];
        if (after != BuildRows.All)
        {
            Draft rest = new(_unsupported) { Reads = build.Draft, Part = after };
            int[] own = Carried(Moved(build, rest));
            int none = probe.Draft.Given.Length == 0 ? -1 : rest.Expressions.Bind(ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Null)), new([]), "Join");
            rest.Given = [.. probe.Draft.Given.Select(_ => none), .. own];
            inputs = [probe.Draft, rest];
        }
        // The next pipeline's columns: those of the side that probes, then those of the one built.
        Draft joined = new(_unsupported) { Inputs = inputs };
        if (onlyLeft) return Moved(build, joined);
        Bound carried = Moved(probe, joined), added = Moved(build, joined);
        var (ofLeftSide, ofRightSide) = buildsLeft ? (added, carried) : (carried, added);

        return Named(joined, ofLeftSide, ofRightSide);

        // The columns of a join whose rows a pipeline has: the left side's, then the right one's under names of their own, without the keys
        // that are one with the left one's.
        Bound? Named(Draft into, Bound leftRows, Bound rightRows, bool quiet = false)
        {
            string[] merged = IrOps.CoalescedRightKeys(kind, join.coalesce, join.leftOn, join.rightOn);
            List<(string Name, int Register, string? WhyNot)> columns = [.. leftRows.Scope.Columns];
            HashSet<string> leftNames = [.. columns.Select(static c => c.Name)], names = [.. leftNames];
            if (kind.IsFull && merged.Length > 0)
            {
                // Rows without a left one have the right one's key, in the type that holds both (the schema's).
                foreach (var (l, r) in join.leftOn.Zip(join.rightOn, static (l, r) => (((ScalarExpr.Column)l).name, ((ScalarExpr.Column)r).name)).DistinctBy(static k => k.Item1))
                {
                    int at = columns.FindIndex(c => c.Name == l);
                    Bound both = new(into, new([("left", columns[at].Register, null), ("right", rightRows.Scope.Find(r), null)]));
                    ScalarExpr leftKey = ScalarExpr.NewColumn("left"), rightKey = ScalarExpr.NewColumn("right");
                    IArrowType a = into.Expressions.TypeOf(columns[at].Register), b = into.Expressions.TypeOf(both.Scope.Find("right"));
                    if (a is not NullType && b is not NullType && !ValueTypes.Same(a, b) && Common(a, b) is not null)
                    {
                        IArrowType wide = ((LogicalType.Arrow)IrOps.InferSchema(join).Fields.First(f => f.Name == l).DataType).arrowType;
                        if (wide is IntegerType && !(Keeps(a, wide) && Keeps(b, wide)))
                        {
                            _unsupported.Add($"Join: one key column of {a.Name} and {b.Name}");
                            return null;
                        }
                        (leftKey, rightKey) = (To(leftKey, a), To(rightKey, b));

                        ScalarExpr To(ScalarExpr key, IArrowType has) => ValueTypes.Same(has, wide) ? key : ScalarExpr.NewCast(key, LogicalType.NewArrow(wide), true);
                    }
                    columns[at] = (l, into.Expressions.Bind(ScalarExpr.NewCoalesce(ListModule.OfArray([leftKey, rightKey])), both.Scope, "Join"), null);
                }
            }
            foreach (var column in rightRows.Scope.Columns)
            {
                if (merged.Contains(column.Name)) continue;
                string name = leftNames.Contains(column.Name) ? column.Name + (join.suffix?.Value ?? IrOps.DefaultRightSuffix) : column.Name;
                if (!names.Add(name))
                {
                    if (!quiet) _unsupported.Add($"Join: two columns named '{name}'");
                    return null;
                }
                columns.Add(column with { Name = name });
            }
            return new(into, new(columns));
        }

        // The join as a merge of its inputs, where their rows come in the order of its keys and merging is not refused (it is the engine's way wherever it can be); null: it is hashed.
        // Each side then is stages of its own, read as the merge needs its rows: a subplan others read too cannot be among them.
        // Whether it is merged depends on the join and what is beneath it alone: what is told of it (RowOrders.Keeps) holds wherever the node stands.
        Bound? Merging(List<int> ofLeft, List<int> ofRight)
        {
            if (!_merge || HoldsShared(join.left) || HoldsShared(join.right)) return null;
            MergeKey[] keys = _orders.Merge(join, out int leftSlot, out int rightSlot);
            if (keys.Length == 0) return null;
            string?[] leftNames = [.. join.leftOn.Select(k => _orders.KeyColumn(join.left, k))], rightNames = [.. join.rightOn.Select(k => _orders.KeyColumn(join.right, k))];
            List<int> leftKeys = [], rightKeys = [];
            foreach (MergeKey key in keys)
            {
                int at = Enumerable.Range(0, leftNames.Length).FirstOrDefault(i => leftNames[i] == key.Left && rightNames[i] == key.Right, -1);
                if (at < 0) return null;
                var (l, r) = (ofLeft[at], ofRight[at]);
                IArrowType a = left.Expressions.TypeOf(l), b = right.Expressions.TypeOf(r);
                // (A name two columns of a side have says nothing of which one is in order.)
                if (left.Scope.Columns.Count(c => c.Name == key.Left) != 1 || right.Scope.Columns.Count(c => c.Name == key.Right) != 1) return null;
                // The columns the orders speak of, as they are or cast to a type that keeps every value: then the key compared is in
                // the column's order, with a null where it has one. A cast that may change a value makes nulls, in no order.
                if (!InOrderOf(left, key.Left, l) || !InOrderOf(right, key.Right, r) || !ValueTypes.Same(ResultType(a), ResultType(b)) || !ArrowOrder.CanOrder(a)) return null;
                leftKeys.Add(l);
                rightKeys.Add(r);
            }
            MergeKind how = kind.IsInner ? MergeKind.Inner : kind.IsLeft ? MergeKind.Left : kind.IsSemi ? MergeKind.Semi : MergeKind.Anti;
            bool leftAlone = kind.IsSemi || kind.IsAnti;
            SortKey[] order = [.. keys.Select(static k => new SortKey(k.Descending, k.NullsLast.IsSome && !k.NullsLast.Value))];
            Draft reader = new(_unsupported)
            {
                Merge = new(left.Draft, right.Draft, Carried(left), leftAlone ? [] : Carried(right), [.. leftKeys], [.. rightKeys], [.. keys.Select(static k => (k.Left, k.Right))], order, how, join.nullsEqual, Checks(leftSlot), Checks(rightSlot)),
            };
            Bound leftRows = Moved(left, reader);
            // Columns that cannot be named are refused whichever way the join is done: said once, by the other way.
            if ((leftAlone ? leftRows : Named(reader, leftRows, Moved(right, reader), quiet: true)) is not { } rows) return null;
            if (leftSlot >= 0) _inOrder.Add(leftSlot);
            if (rightSlot >= 0) _inOrder.Add(rightSlot);
            _merged++;
            // Its rows come in the left side's order, whether the plan asks for it or not: what a join above it may merge by.
            _orders.Keeps(join);
            return rows;

            // Whether a key's register holds the values of the column it reads (RowOrders.KeyColumn), each as it is.
            static bool InOrderOf(Bound side, string column, int key)
            {
                int register = side.Scope.Find(column);
                if (register == ExpressionBinder.None || side.Expressions.TypeOf(register) is NullType) return false;
                return key == register || side.Expressions.TypeOf(register) is IntegerType && side.Expressions.TypeOf(key) is IntegerType && Keeps(side.Expressions.TypeOf(register), side.Expressions.TypeOf(key));
            }

        }

        // The rows of a side with a table of their keys.
        JoinSink SinkOf(Bound side, List<int> keys, bool marks)
        {
            IArrowType[] types = [.. ofLeft.Zip(ofRight, (l, r) => left.Expressions.TypeOf(l) is NullType ? right.Expressions.TypeOf(r) : left.Expressions.TypeOf(l))];
            return new([.. Carried(side).Select(r => ColumnOf(side, r))], [.. keys.Select(r => ColumnOf(side, r))], types, join.nullsEqual, marks);
        }

        // The keys of both sides, pair by pair; null: one is not supported (noted).
        (List<int> Left, List<int> Right)? Keys()
        {
            List<int> ofLeft = [], ofRight = [];
            foreach (var (l, r) in join.leftOn.Zip(join.rightOn))
            {
                if (Key(l, r) is not var (one, other)) return null;
                ofLeft.Add(one);
                ofRight.Add(other);
            }
            return (ofLeft, ofRight);
        }

        // The keys of a pair as registers of one type.
        (int, int)? Key(ScalarExpr l, ScalarExpr r)
        {
            int one = left.Expressions.BindKey(l, left.Scope, "Join"), other = right.Expressions.BindKey(r, right.Scope, "Join");
            if (one == ExpressionBinder.None || other == ExpressionBinder.None) return null;
            IArrowType a = left.Expressions.TypeOf(one), b = right.Expressions.TypeOf(other);
            if (a is NullType || b is NullType || ValueTypes.Same(ResultType(a), ResultType(b))) return (one, other);
            if (Common(a, b) is not { } common)
            {
                _unsupported.Add($"Join: keys of {a.Name} and {b.Name}");
                return null;
            }
            // A value that the common type does not hold equals none of the other side's: as a null, which matches nothing.
            bool keeps = Keeps(a, common) && Keeps(b, common);
            if (!keeps && join.nullsEqual)
            {
                _unsupported.Add($"Join: keys of {a.Name} and {b.Name} where nulls are equal");
                return null;
            }
            one = As(left, l, a, common);
            other = As(right, r, b, common);
            return one == ExpressionBinder.None || other == ExpressionBinder.None ? null : (one, other);
        }

        static bool Keeps(IArrowType from, IArrowType to) => FilterShapes.castKeepsValuesOf(LogicalType.NewArrow(from), LogicalType.NewArrow(to));

        static int As(Bound side, ScalarExpr key, IArrowType has, IArrowType wanted) => side.Expressions.Bind(
            ValueTypes.Same(has, wanted) ? key : ScalarExpr.NewCast(key, LogicalType.NewArrow(wanted), Keeps(has, wanted)), side.Scope, "Join");

        // A type that holds the numbers of both, where they are integers or decimals.
        static IArrowType? Common(IArrowType a, IArrowType b)
        {
            if (a is IntegerType && b is IntegerType)
                return ((IArrowType[])[a, b, Int16Type.Default, Int32Type.Default, Int64Type.Default]).FirstOrDefault(t => Keeps(a, t) && Keeps(b, t)) ?? new Decimal128Type(20, 0);
            int? ofA = Places(a), ofB = Places(b);
            return ofA is { } x && ofB is { } y ? new Decimal128Type(38, Math.Max(x, y)) : null;
        }

        static int? Places(IArrowType type) => type switch
        {
            IntegerType => 0,
            Decimal128Type d => d.Scale,
            _ => null,
        };
    }

    /// <summary>Whether a subplan that several nodes read is among the nodes of <paramref name="plan"/>: its stage is not one to run for one reader alone.</summary>
    private bool HoldsShared(LogicalPlan plan) => plan is LogicalPlan.Shared shared && _uses[shared.id] > 1 || LogicalPlanOps.getInputs(plan).Any(HoldsShared);

    /// <summary>The source an order leans on, where it has that checked: whoever reads rows by that order then checks them too.</summary>
    private string? Checks(int slot) => slot >= 0 && _sources[slot] is SourceBinding.Table { source: IBatchSource { ChecksOrder: true } source } ? source.Name : null;

    /// <summary>
    /// Which side is built: the one with fewer rows, where both may be. The left side's rows must stay in order where the
    /// plan says so, and only those of the side that probes do, or those of a build side read again (a semi or anti join's).
    /// </summary>
    private bool BuildsLeft(LogicalPlan.Join join) =>
        !join.how.IsFull && (!join.maintainOrder || join.how.IsSemi || join.how.IsAnti)
        && (_build is { } side ? side == JoinSide.Left : _estimates.Rows(join.left) < _estimates.Rows(join.right));

    /// <summary>
    /// Whether the left side is read first although the right one is built: its rows must stay in order, but it has so few
    /// that most right ones match none of them. Those are left out before the table is made.
    /// </summary>
    private bool ReadsLeftFirst(LogicalPlan.Join join) =>
        join.maintainOrder && (join.how.IsInner || join.how.IsLeft)
        && (_build is { } side ? side == JoinSide.Left : _estimates.Rows(join.left) is var rows && rows <= MostHeld && FewerBy * rows < _estimates.Rows(join.right) && _estimates.Knows(join.left));

    /// <summary>How many times fewer: the left side is held, and the right one searches a table before it is one.</summary>
    private const double FewerBy = 4;

    /// <summary>And the most rows it may have for that: a limit behind the join no longer stops it, and all of them are in memory.</summary>
    private const double MostHeld = 4_000_000;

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
                if (rows.Expressions.CanBeKey(register, "Distinct")) keys.Add(new(register, rows.Expressions.TypeOf(register), rows.Expressions.StorageOf(register)));
            }
            else if (rows.Scope.WhyNot(name) is { } why) _unsupported.Add($"Distinct: {why}");
        }
        // The first of equal rows is the input's first also where the order they come out in is free; it is any of them when
        // they are equal to the bit (floating values may not be: 0.0 and -0.0).
        bool differ = subset is not null || keys.Any(static k => k.Type is HalfFloatType or FloatType or DoubleType);
        DistinctSink sink = new([.. Carried(rows).Select(r => ColumnOf(rows, r))], [.. keys.DistinctBy(static k => k.Register)], inOrder || keep.IsFirst && differ);
        return Moved(rows, Follow(rows.Draft, sink));
    }

    /// <summary>The groups of the rows by <paramref name="keys"/> (none: one group), <paramref name="inOrder"/> of first appearance or in any, as the keys, then <paramref name="results"/>: expressions over aggregates; with <paramref name="sets"/> of each level, and behind them the columns that are the levels' own.</summary>
    private Bound? Aggregation((string Name, ScalarExpr Value)[] keys, (string Name, ScalarExpr Value)[] results, ScalarExpr? having, bool inOrder, Bound input, string node,
        (GroupingLevel[] Levels, (string Name, IArrowType Type)[] Own)? sets = null, LogicalPlan.GroupBy? asRowsCome = null)
    {
        if (WindowedArguments(input, [.. keys.Select(static k => k.Value)], [.. results.Select(static r => r.Value)], node) is not var (with, keyValues, values)) return null;
        // (Rows that go through a stage of windows first are held there. No plan gets here so today: with keys only a key is windowed,
        // and one that is, is no column of an order.)
        if (with.Draft != input.Draft) asRowsCome = null;
        input = with;
        keys = [.. keys.Zip(keyValues, static (k, value) => (k.Name, value))];
        results = [.. results.Zip(values, static (r, value) => (r.Name, value))];
        ExpressionBinder before = input.Expressions;
        int[] keyRegisters = [.. keys.Select(k => before.BindKey(k.Value, input.Scope, node))];
        List<Aggregate> aggregates = [];
        ScalarExpr?[] over = [.. results.Select(r => OverAggregates(r.Value, input, aggregates, node))];
        ScalarExpr? kept = having is null ? null : OverAggregates(having, input, aggregates, node);
        if (sets is not null && keyRegisters.Contains(ExpressionBinder.None)) return null; // noted
        GroupKey[] groups = [.. keyRegisters.Where(static r => r != ExpressionBinder.None).Select(r => new GroupKey(r, before.TypeOf(r), before.StorageOf(r)))];
        Draft after = sets is not null ? Follow(input.Draft, new GroupingSetsSink(groups, [.. aggregates], inOrder, sets.Value.Levels))
            : asRowsCome is not null && AsRowsCome(asRowsCome) is { } grouped ? new Draft(_unsupported) { Grouped = grouped }
            : Follow(input.Draft, new AggregateSink(groups, [.. aggregates], inOrder));

        List<(string, int, string?)> columns = [.. keys.Zip(keyRegisters, (key, register) =>
            (key.Name, register == ExpressionBinder.None ? register : after.Read(after.Expressions.Column(before, register)), (string?)null))];
        Scope computed = new([.. aggregates.Select((a, i) => (AggregateName(i), after.Read(after.Expressions.Column(a)), (string?)null))]);
        (string, int, string?)[] own = [.. (sets?.Own ?? []).Select(c => (c.Name, after.Read(after.Expressions.Column(c.Name, c.Type)), (string?)null))];
        if (kept is not null && after.Expressions.BindPredicate(kept, computed, node) is { } predicate) after.Expressions.Steps.Add(new FilterStep(predicate));
        columns.AddRange(results.Zip(over, (result, e) => (result.Name, e is null ? ExpressionBinder.None : after.Expressions.Bind(e, computed, node), (string?)null)));
        return new(after, new([.. columns, .. own]));

        // The grouping done as its rows come, where they are known to come group after group and that is not refused (it is the engine's way wherever it can be); null: all the groups
        // are made first. The input then is stages of its own: a subplan others read too cannot be among them.
        GroupDraft? AsRowsCome(LogicalPlan.GroupBy group)
        {
            if (keyRegisters.Length == 0 || keyRegisters.Contains(ExpressionBinder.None) || HoldsShared(group.input)) return null;
            ColumnOrder[] order = _orders.Grouping(group, out int slot);
            if (order.Length == 0) return null;
            List<int> ordered = [];
            foreach (ColumnOrder column in order)
            {
                // The columns the order speaks of, as they are, each a key. (A name two columns have says nothing of which one is in order.)
                int register = input.Scope.Find(column.Column);
                if (input.Scope.Columns.Count(c => c.Name == column.Column) != 1 || register == ExpressionBinder.None || !keyRegisters.Contains(register)) return null;
                if (before.TypeOf(register) is NullType || !ArrowOrder.CanOrder(before.TypeOf(register))) return null;
                ordered.Add(register);
            }
            if (!keyRegisters.All(ordered.Contains)) return null;
            if (slot >= 0) _inOrder.Add(slot);
            _grouped++;
            // Its groups come in the order of the rows, whether the plan asks for it or not: what a join above may merge by, a sort be left out for.
            _orders.Keeps(group);
            // (In the order they are met, which is the one asked for where one is.)
            return new(input.Draft, new AggregateSink(groups, [.. aggregates], inOrder: false), [.. ordered], [.. order.Select(static o => o.Column)],
                [.. order.Select(static o => new SortKey(o.Descending, o.NullsLast.IsSome && !o.NullsLast.Value))], Checks(slot));
        }
    }

    /// <summary>The groups of the rows by each level's keys, one level behind another, as the columns of <paramref name="schema"/>.</summary>
    private Bound? GroupingSets(LogicalGroupingSetsSpec spec, Bound input, LogicalSchema schema)
    {
        const string node = "GroupingSets";
        int before = _unsupported.Count;
        if (spec.KeyAliases.Length > GroupingSetsSink.MostKeys) _unsupported.Add($"{node}: more than {GroupingSetsSink.MostKeys} keys");
        HashSet<string> computed = [.. spec.KeyAliases.Select(static k => k.Item1), .. spec.Aggs.Select(static a => a.Item1)];
        // The other columns are the levels' own.
        (string Name, IArrowType Type)[] own = [.. schema.Fields.Where(f => !computed.Contains(f.Name)).Select(static f => (f.Name, f.DataType is LogicalType.Arrow { arrowType: var type } ? type : NullType.Default))];
        List<GroupingLevel> levels = [];
        foreach (var (keys, values) in spec.Levels)
        {
            if (values.FirstOrDefault(v => computed.Contains(v.Key)).Key is { } twice) _unsupported.Add($"{node}: a level's own value for the column '{twice}'");
            levels.Add(new([.. keys.Distinct()], [.. own.Select(c => Own(c.Name, c.Type, values)).OfType<Literal>()]));
        }
        if (_unsupported.Count > before) return null;
        if (Aggregation([.. spec.KeyAliases.Select(static k => (k.Item1, k.Item2))], [.. spec.Aggs.Select(static a => (a.Item1, a.Item2))], null, spec.MaintainOrder, input, node, ([.. levels], own)) is not { } groups) return null;
        return groups with { Scope = new([.. spec.OutputColumns.Select(name => groups.Scope.Columns.First(c => c.Name == name))]) };

        // The value of a level for a column of its own; null when it has none that the column holds (noted).
        Literal? Own(string name, IArrowType type, FSharpMap<string, ScalarExpr> values)
        {
            if (values.TryGetValue(name, out ScalarExpr? value) && value is ScalarExpr.Literal literal)
            {
                if (literal.value is LiteralValue.Null) return new(type, StorageType.Null, null);
                ExpressionBinder alone = new([]);
                if (alone.Bind(literal, new([]), node) is var register and not ExpressionBinder.None && ValueTypes.Same(alone.TypeOf(register), type) && alone.Literals is [var only]) return only; // (a list without items is no stored literal)
            }
            string part = $"{node}: the column '{name}', which is not a literal of one type in each level";
            if (!_unsupported.Contains(part)) _unsupported.Add(part);
            return null;
        }
    }

    // The columns an expression over aggregates reads them as.
    private static string AggregateName(int number) => $"aggregate {number}";

    /// <summary>
    /// An expression with its aggregates bound (equal ones once, into <paramref name="aggregates"/>) and read as columns;
    /// null when one of them, or what is beside them, is not supported (noted).
    /// </summary>
    private ScalarExpr? OverAggregates(ScalarExpr expression, Bound input, List<Aggregate> aggregates, string node)
    {
        bool supported = true;
        ScalarExpr over = Map(expression);
        return supported ? over : null;

        ScalarExpr Map(ScalarExpr e)
        {
            switch (e)
            {
                // The least and the greatest of a group's distinct values are those of all its values.
                case ScalarExpr.Aggregation { expr.Value: ScalarExpr.Function { func.IsUnique: true, args: [var values] } } extreme when IsExtreme(extreme.kind):
                    return Map(ScalarExpr.NewAggregation(extreme.kind, FSharpOption<ScalarExpr>.Some(values), false));
                // The value of the row whose key is the least or the greatest, of the first such row (`g.MinBy(k)`): rows without a
                // key are passed over, and the first of the others in the key's order is taken.
                case ScalarExpr.Function { func: { IsMinBy: true } or { IsMaxBy: true }, args: [var value, var by] } extremum:
                {
                    // (A NaN among floating keys would be the greatest: no front end writes one bare, they order by FloatOrderKey.)
                    // (The key is not computed for that: it is the rows' with a key, and of those the conditions before it leave.)
                    if (ListOf(by) is not { Value: var key } || input.Expressions.TypeOf(key, input.Scope, node) is null or HalfFloatType or FloatType or DoubleType)
                    {
                        Refuse(e);
                        supported = false;
                        return e;
                    }
                    ScalarExpr has = ScalarExpr.NewUnary(UnaryOp.IsNotNull, by);
                    ScalarExpr ordered = ScalarExpr.NewSortBy(ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([value, has]), LogicalType.Unknown),
                        ListModule.OfArray([new SortOrder(ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([by, has]), LogicalType.Unknown), extremum.func.IsMaxBy, false)]));
                    return Map(ScalarExpr.NewAggregation(AggKind.First, FSharpOption<ScalarExpr>.Some(ordered), false));
                }
                // The first or the last value of the rows a condition holds for, or of what steps leave of a group's rows
                // (`g.Where(p).First()`, `g.OrderBy(k).First()`).
                case ScalarExpr.Aggregation { isDistinct: false, expr.Value: var written } pick
                    when (pick.kind.IsFirst || pick.kind.IsLast || pick.kind.IsFirstNonNull || pick.kind.IsLastNonNull) && (Step(written) is not null || Where(written) is not null) && ListOf(written) is { } rows:
                {
                    // By a condition alone, or in one order of keys that are compared as the rows come, the rows are taken as they come: no
                    // value but that of the row a group goes by is kept, and of an order the keys of that row.
                    // (A list, a map or a struct is no value kept by a group's number: it is an item of the list below.)
                    if (rows.Steps is [] or [{ Kind: RowStepKind.Sort }] && input.Expressions.TypeOf(rows.Value, input.Scope, node) is { } held && StorageTypes.TryOf(held) is not null
                        && rows.Steps.SelectMany(static s => s.Of).All(k => k.Expr is ScalarExpr.Literal || input.Expressions.TypeOf(k.Expr, input.Scope, node) is { } type && ExpressionBinder.PicksBy(type)))
                    {
                        ScalarExpr none = ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Null));
                        ScalarExpr Read(ScalarExpr of) => rows.Condition is null ? of : ScalarExpr.NewConditional(rows.Condition, of, none);
                        // (A key that is one value orders nothing.)
                        SortOrder[] by = [.. rows.Steps.SelectMany(static s => s.Of).Where(static k => k.Expr is not ScalarExpr.Literal).Select(k => new SortOrder(Read(k.Expr), k.Descending, k.NullsLast))];
                        var read = (ScalarExpr.Aggregation)ScalarExpr.NewAggregation(pick.kind, FSharpOption<ScalarExpr>.Some(Read(rows.Value)), false);
                        if (input.Expressions.Aggregate(read, input.Scope, node, e, rows.Condition, by.Length == 0 ? [] : [new(RowStepKind.Sort, by)]) is { } picked) return Known(picked);
                        supported = false;
                        return e;
                    }
                    // Behind other steps: the one item of the list they leave, of the rows with a value where those alone
                    // count, turned around for the last, cut to its first.
                    List<ExpressionBinder.WrittenStep> steps = [.. rows.Steps];
                    if (pick.kind.IsFirstNonNull || pick.kind.IsLastNonNull) steps.Add(new(RowStepKind.Keep, [new(ScalarExpr.NewUnary(UnaryOp.IsNotNull, rows.Value), false, false)]));
                    if (pick.kind.IsLast || pick.kind.IsLastNonNull) steps.Add(new(RowStepKind.Reverse, []));
                    steps.Add(new(RowStepKind.Slice, [], 0, 1));
                    ScalarExpr list = Listed(rows with { Steps = [.. steps] }, e, rows.Steps.Length);
                    return ScalarExpr.NewFunction(ScalarFunction.ListGet, ListModule.OfArray([list, ScalarExpr.NewLiteral(LiteralValue.NewInt64(0))]), LogicalType.Unknown);
                }
                // How many values the rows a condition holds for have, each counted once, a null one of them (`g.Where(p).Select(v).Distinct().Count()`).
                case ScalarExpr.Aggregation { kind.IsCount: true, isDistinct: true, expr.Value: var filtered } when Where(filtered) is var (value, condition):
                {
                    ScalarExpr none = ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Null));
                    var read = (ScalarExpr.Aggregation)ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(ScalarExpr.NewConditional(condition, value, none)), true);
                    if (input.Expressions.Aggregate(read, input.Scope, node, e, condition) is { } counted) return Known(counted);
                    supported = false;
                    return e;
                }
                // An aggregate of the rows a condition holds for (`g.Where(p).Sum(v)`): one that passes nulls over reads the value
                // where the condition is true and a null elsewhere; the rows counted are the true ones.
                case ScalarExpr.Aggregation { expr.Value: var filtered } some when !some.kind.IsList && Where(filtered) is var (value, condition):
                {
                    AggKind kind = some.kind;
                    bool passesNulls = kind.IsSum || kind.IsSumOrNull || kind.IsMean || IsExtreme(kind) || kind.IsCount || kind.IsLen || kind.IsStd || kind.IsVar || kind.IsMedian || kind.IsQuantile;
                    // (Not the first or the last value, which may be a null of its own; not distinct values, a null being one of them: but
                    // for the least and the greatest, which are those of the distinct values.)
                    if (!passesNulls || some.isDistinct && !IsExtreme(kind))
                    {
                        Refuse(e);
                        supported = false;
                        return e;
                    }
                    ScalarExpr none = ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Null));
                    ScalarExpr read = ScalarExpr.NewConditional(condition, kind.IsLen ? ScalarExpr.NewLiteral(LiteralValue.NewInt32(1)) : value, none);
                    return Map(ScalarExpr.NewAggregation(kind.IsLen ? AggKind.Count : kind, FSharpOption<ScalarExpr>.Some(read), false));
                }
                // A list of some of the group's rows, in an order of its own, of each value once (`Implode` over the steps, or `List` over them).
                case ScalarExpr.Function { func.IsImplode: true, args: { Length: 1 } or [_, ScalarExpr.Literal { value: LiteralValue.Bool }] } listed when ListOf(listed.args.Head) is { } rows:
                    return Listed(rows, e);
                case ScalarExpr.Aggregation { kind.IsList: true, isDistinct: false, expr.Value: var written } when (Step(written) is not null || Where(written) is not null) && ListOf(written) is { } rows:
                    return Listed(rows, e);
                case ScalarExpr.Aggregation a:
                {
                    if (input.Expressions.Aggregate(a, input.Scope, node) is not { } aggregate)
                    {
                        supported = false;
                        return e;
                    }
                    return Known(aggregate);
                }
                // (A list over steps that are not built, or in an order that is not: by keys after rows were left out by their number.)
                case ScalarExpr.Function { func.IsImplode: true }:
                    Refuse(e);
                    supported = false;
                    return e;
                case ScalarExpr.Function { func.IsNUnique: true, args: [var values], returnType: var type }:
                {
                    ScalarExpr count = Map(ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(values), true));
                    return type is LogicalType.Arrow ? ScalarExpr.NewCast(count, type, false) : count;
                }
                case ScalarExpr.Column c:
                    supported = false;
                    Note($"{node}: column '{c.name}' beside aggregates: {ExactExpressions.Text(expression)}");
                    return e;
                case ScalarExpr.Literal:
                    return e;
                case var _ when ReadsRowsItsOwnWay(e):
                    Refuse(e);
                    supported = false;
                    return e;
                default:
                    return ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(Map), e);
            }
        }

        void Refuse(ScalarExpr e) => Note($"{node}: {ExactExpressions.Text(e)}");

        // The column of an aggregate, bound once.
        ScalarExpr Known(Aggregate aggregate)
        {
            int known = aggregates.FindIndex(aggregate.IsSameAs);
            if (known < 0)
            {
                known = aggregates.Count;
                aggregates.Add(aggregate);
            }
            return ScalarExpr.NewColumn(AggregateName(known));
        }

        // A list of the values of what steps leave of a group's rows, in the order they put them.
        // (`written`: how many of the steps the plan wrote; those behind them are the engine's own, which leave rows out of what it keeps alone.)
        ScalarExpr Listed(ListRows rows, ScalarExpr whole, int written = int.MaxValue)
        {
            ScalarExpr none = ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Null));
            // A value, a key and a condition are those of the rows kept alone: what fails on a row left out (a checked conversion) does
            // not fail the query. A row a condition is not true for reaches no later step; which rows a slice or the first of each
            // value leave is known of no row alone, and what could fail behind one is not computed.
            ScalarExpr? holds = rows.Condition;
            ScalarExpr Read(ScalarExpr of) => holds is null ? of : ScalarExpr.NewConditional(holds, of, none);
            List<ExpressionBinder.WrittenStep> steps = [];
            bool leftByNumber = false;
            // (What a step before read is computed on those rows already: it fails on none that a later step leaves out.)
            List<ScalarExpr> read = [];
            bool Fails(ScalarExpr of) => leftByNumber && !read.Contains(of) && input.Expressions.MayFail(of, input.Scope, node);
            foreach (var (step, number) in rows.Steps.Select(static (s, i) => (s, i)))
            {
                if (step.Of.Any(o => Fails(o.Expr))) return Refused();
                read.AddRange(step.Of.Select(static o => o.Expr));
                // (A key that is one value orders nothing.)
                SortOrder[] of = [.. step.Of.Where(o => step.Kind != RowStepKind.Sort || o.Expr is not ScalarExpr.Literal).Select(o => new SortOrder(Read(o.Expr), o.Descending, o.NullsLast))];
                if (step.Kind != RowStepKind.Sort || of.Length > 0) steps.Add(step with { Of = of });
                if (step.Kind == RowStepKind.Keep) holds = holds is null ? step.Of[0].Expr : ScalarExpr.NewConditional(holds, step.Of[0].Expr, ScalarExpr.NewLiteral(LiteralValue.NewBool(false)));
                leftByNumber |= number < written && step.Kind is RowStepKind.Slice or RowStepKind.Once;
            }
            // (The value is that of the rows all the steps leave.)
            if (Fails(rows.Value)) return Refused();
            var list = (ScalarExpr.Aggregation)ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(Read(rows.Value)), false);
            if (rows.Condition is null && steps.Count == 0) return Map(list);
            if (input.Expressions.Aggregate(list, input.Scope, node, ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(rows.Written), false), rows.Condition, [.. steps]) is { } aggregate) return Known(aggregate);
            supported = false;
            return list;

            ScalarExpr Refused()
            {
                Refuse(whole);
                supported = false;
                return whole;
            }
        }

        void Note(string part)
        {
            if (!_unsupported.Contains(part)) _unsupported.Add(part);
        }
    }

    /// <summary>Whether an aggregate in an expression is one of other rows than its node's (a window's, a subquery's), or orders them.</summary>
    private static bool ReadsRowsItsOwnWay(ScalarExpr e) => e is ScalarExpr.Window or ScalarExpr.Subquery or ScalarExpr.SortBy or ScalarExpr.Slice or ScalarExpr.Udf or ScalarExpr.OuterColumn;

    /// <summary>Whether an expression aggregates the rows of its node.</summary>
    private static bool HasAggregate(ScalarExpr e) => e is ScalarExpr.Aggregation or ScalarExpr.Function { func.IsNUnique: true }
        || e is ScalarExpr.Function { func.IsImplode: true, args: { Length: 1 } or [_, ScalarExpr.Literal { value: LiteralValue.Bool }] } listed && ListOf(listed.args.Head) is not null
        || !ReadsRowsItsOwnWay(e) && ScalarExprOps.children(e).Any(HasAggregate);

    private static bool IsExtreme(AggKind kind) => kind.IsMin || kind.IsMax || kind.IsMinNanLargest || kind.IsMaxNanLargest;

    /// <summary>
    /// The rows of a group a list is of (SEMANTICS.md, "A group's list over steps"): the value of each, the condition whose rows
    /// alone are taken (null: all; the conditions the steps begin with), and the steps behind it as they are written, the first to
    /// run first, their conditions, keys and values as each row has them. <paramref name="Written"/> is the value under all the steps, as the plan has it.
    /// </summary>
    private sealed record ListRows(ScalarExpr Value, ScalarExpr? Condition, ExpressionBinder.WrittenStep[] Steps, ScalarExpr Written);

    /// <summary>What a step over the rows of a sequence is over (the rows left by `Filter`, put in order by `SortBy`, counted off by `Slice`, turned by `ReverseRows`); null: the expression is no such step.</summary>
    private static ScalarExpr? Step(ScalarExpr e) => e switch
    {
        ScalarExpr.Function { func: { IsFilter: true }, args: [var inner, _] } => inner,
        ScalarExpr.Function { func: { IsReverseRows: true }, args: [var inner] } => inner,
        ScalarExpr.SortBy sorted => sorted.expr,
        ScalarExpr.Slice sliced => sliced.target,
        _ => null,
    };

    /// <summary>
    /// The list that <c>Implode</c> (or <c>List</c>) over a value of each row is, the value under steps or not, each over the rows the
    /// steps before it left, in the order they put them: the rows a condition holds for (`Filter`), the first row of each value
    /// (`Filter` by `IsFirstDistinct`), the rows in the order of keys (`SortBy`; one right over another: by its own keys first), some
    /// by their number (`Slice`; an offset below 0 counts from the end) and backwards (`ReverseRows`). A condition, a key and the
    /// values taken once are written as the value is, under the steps before theirs, step for step (a column under none of them only
    /// where those steps are conditions), and are read as each row's. Null for what is no such list.
    /// </summary>
    private static ListRows? ListOf(ScalarExpr e)
    {
        // A value computed from those of the rows a condition holds for (`g.Where(p).Select(x => (long)x.A)`): the computed values of those rows.
        if (Step(e) is null) return Where(e) is var (computed, holds) ? new(computed, holds, [], e) : IsOfARow(e) ? new(e, null, [], e) : null;
        // The steps, the first to run first.
        List<ScalarExpr> steps = [];
        ScalarExpr value = e;
        for (; Step(value) is { } inner; value = inner) steps.Add(value);
        steps.Reverse();
        if (!IsOfARow(value)) return null;
        ScalarExpr? condition = null;
        List<ExpressionBinder.WrittenStep> then = [];
        for (int depth = 0; depth < steps.Count; depth++)
        {
            switch (steps[depth])
            {
                case ScalarExpr.Function { func.IsFilter: true, args: [_, ScalarExpr.Function { func.IsIsFirstDistinct: true, args: [var first] }] }:
                    if (Under(first, depth) is not { } distinct) return null;
                    then.Add(new(RowStepKind.Once, [new(distinct, false, false)]));
                    break;
                case ScalarExpr.Function { func.IsFilter: true, args: [_, var kept] }:
                    if (Under(kept, depth) is not { } also) return null;
                    // The conditions before any other step leave their rows out as the values come: no value of those is kept.
                    // (The second is computed on the rows the first left alone: what it would fail on elsewhere does not fail the query.)
                    if (then.Count == 0) condition = condition is null ? also : ScalarExpr.NewConditional(condition, also, ScalarExpr.NewLiteral(LiteralValue.NewBool(false)));
                    else then.Add(new(RowStepKind.Keep, [new(also, false, false)]));
                    break;
                case ScalarExpr.SortBy { by: var orders }:
                {
                    List<SortOrder> keys = [];
                    foreach (SortOrder order in orders)
                    {
                        if (Under(order.Expr, depth) is not { } key) return null;
                        keys.Add(new(key, order.Descending, order.NullsLast));
                    }
                    // A later order is the first: rows it ties stay as the earlier one put them.
                    if (then is [.., { Kind: RowStepKind.Sort } before]) then[^1] = before with { Of = [.. keys, .. before.Of] };
                    else then.Add(new(RowStepKind.Sort, [.. keys]));
                    break;
                }
                case ScalarExpr.Slice { offset: var offset, length: var length }:
                    then.Add(new(RowStepKind.Slice, [], offset, length));
                    break;
                case ScalarExpr.Function { func.IsReverseRows: true }:
                    then.Add(new(RowStepKind.Reverse, []));
                    break;
                default:
                    return null;
            }
        }
        return new(value, condition, [.. then], e);

        // A value written under the first `depth` steps (as the list's is, step for step, or a computation over such values), as each row has it.
        ScalarExpr? Under(ScalarExpr part, int depth)
        {
            if (Step(part) is { } inner) return depth > 0 && IsSameStep(part, steps[depth - 1]) ? Under(inner, depth - 1) : null;
            // A column that is under no step is each row's where the steps so far only left rows out; after rows were put in
            // another order it would be read in the old one.
            if (part is ScalarExpr.Column && !steps.Take(depth).All(static s => s is ScalarExpr.Function { func.IsFilter: true })) return null;
            if (part is ScalarExpr.Window or ScalarExpr.Aggregation || part is ScalarExpr.Function { func: var f } && ScalarExprOps.isFrameFunction(f) || ReadsRowsItsOwnWay(part)) return null;
            bool all = true;
            ScalarExpr whole = ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(child =>
            {
                ScalarExpr? under = Under(child, depth);
                all &= under is not null;
                return under ?? child;
            }), part);
            return all ? whole : null;
        }

        static bool IsSameStep(ScalarExpr one, ScalarExpr other) => (one, other) switch
        {
            (ScalarExpr.Function { func.IsFilter: true, args: [_, var p] }, ScalarExpr.Function { func.IsFilter: true, args: [_, var q] }) => p.Equals(q),
            (ScalarExpr.Function { func.IsReverseRows: true }, ScalarExpr.Function { func.IsReverseRows: true }) => true,
            (ScalarExpr.SortBy a, ScalarExpr.SortBy b) => a.by.Equals(b.by),
            (ScalarExpr.Slice a, ScalarExpr.Slice b) => a.offset == b.offset && a.length == b.length,
            _ => false,
        };
    }

    /// <summary>
    /// A value of the rows a condition holds for (<c>Filter</c> of a value of each row, or a value computed from such ones, all by one
    /// condition: `g.Where(p).Sum(x => (long)x.A)` casts what the filter leaves; a filter inside another: the rows both conditions
    /// hold for): the value as each row has it, and the condition. Null for another expression.
    /// </summary>
    private static (ScalarExpr Value, ScalarExpr Condition)? Where(ScalarExpr? e)
    {
        if (e is null) return null;
        ScalarExpr? condition = null;
        bool one = true;
        ScalarExpr value = Whole(e);
        return one && condition is not null && IsOfARow(value) ? (value, condition) : null;

        ScalarExpr Whole(ScalarExpr part)
        {
            if (part is not ScalarExpr.Function { func.IsFilter: true }) return ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(Whole), part);
            if (ListOf(part) is not { Condition: { } kept, Steps: [] } rows)
            {
                one = false;
                return part;
            }
            one &= condition is null || condition.Equals(kept);
            condition ??= kept;
            return rows.Value;
        }
    }

    // Whether an expression has one value for each row, read from that row alone.
    private static bool IsOfARow(ScalarExpr e) => !ReadsOtherRows(e) && !ReadsRowsItsOwnWay(e) && ScalarExprOps.children(e).All(IsOfARow);

    private Bound Sort(SortOrder[] orderings, Bound input)
    {
        if (orderings.Length == 0) return input;
        var (rows, values) = Windowed(input, [.. orderings.Select(static o => o.Expr)], "Sort");
        List<(KeptColumn, SortKey)> keys = [];
        foreach (var (order, value) in orderings.Zip(values))
        {
            int key = BindOrNone(rows, value, "Sort");
            if (key != ExpressionBinder.None && rows.Expressions.CanBeKey(key, "Sort")) keys.Add((ColumnOf(rows, key), new(order.Descending, !order.NullsLast)));
        }
        input = Without(rows, input.Scope.Columns.Count);
        return Moved(input, Follow(input.Draft, new SortSink([.. Carried(input).Select(r => ColumnOf(input, r))], [.. keys])));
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
                if (register == ExpressionBinder.None || draft.Columns.Find(c => c.Register == register) is not { } column) return null;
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
        if (_sources[index] is not SourceBinding.Table { source: IBatchSource source })
        {
            _unsupported.Add($"Scan: {(_sources[index] is SourceBinding.Table { source: var other } ? $"the source '{other.Name}'" : "an in-memory collection")} (it gives no Arrow batches)");
            return null;
        }
        Draft draft = new(_unsupported) { Source = source, Slot = index };
        _scans.Add(draft);
        Dictionary<string, int> ordinals = source.Schema.Fields.Select(static (f, i) => (f.Name, i)).ToDictionary();
        return new(draft, new([.. schema.Fields.Select(f => !ordinals.ContainsKey(f.Name)
            ? (f.Name, ExpressionBinder.None, $"Scan: the source '{source.Name}' has no column '{f.Name}'")
            : Column(f, "Scan", (name, type) =>
        {
            int register = draft.Expressions.Column(name, type);
            draft.Columns.Add(new(ordinals[name], name, type, register));
            return register;
        }))]));
    }

    private static (string, int, string?) Column(LogicalField field, string node, Func<string, IArrowType, int> register) =>
        field.DataType is LogicalType.Arrow { arrowType: var type } && StorageTypes.Carried(type) is not null
            ? (field.Name, register(field.Name, ValueTypes.ValueType(type)), null)
            : (field.Name, ExpressionBinder.None, $"{node} column '{field.Name}' of type {field.DataType.Display}");

    // The nodes the engine does not run, named without their text (a union's own text fails under Native AOT).
    private static string Name(LogicalPlan plan) => plan switch
    {
        LogicalPlan.JoinAsOf => "JoinAsOf",
        LogicalPlan.Lateral => "Lateral",
        LogicalPlan.Unpivot => "Unpivot",
        LogicalPlan.Reverse or { IsReverse: true } => "Reverse",
        LogicalPlan.SkipLast => "SkipLast",
        LogicalPlan.HorizontalConcat => "HorizontalConcat",
        _ => "An unknown node",
    };
}
