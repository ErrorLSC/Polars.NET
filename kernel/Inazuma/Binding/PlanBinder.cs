using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// Turns a plan into <see cref="Stage"/>s: names into registers, expressions into programs. Projections and renames only
/// say which register a name is; an aggregation or a sort ends a stage, and what is above it reads its columns in the
/// next. Everything the engine does not run is collected, then refused at once.
/// </summary>
internal sealed class PlanBinder
{
    /// <summary>A stage as it is bound.</summary>
    private sealed class Draft(List<string> unsupported, bool follows)
    {
        public ExpressionBinder Expressions { get; } = new(unsupported);

        public List<SourceColumn> Columns { get; } = [];

        public List<(long Skip, long Take)> Limits { get; } = [];

        public IBatchSource? Source { get; set; }

        /// <summary>What gathers its rows; null for the last stage.</summary>
        public StageSink? Sink { get; set; }

        /// <summary>A register for the next column of the stage before.</summary>
        public int Read(int register)
        {
            Columns.Add(new(Columns.Count, "", Expressions.TypeOf(register), register));
            return register;
        }

        /// <summary>The stage, its rows given as the registers <paramref name="output"/>.</summary>
        public Pipeline Pipeline(int[] output) => Execution.Pipeline.Pruned(new(Source, follows, [.. Columns], [.. Expressions.Steps], output, [.. Expressions.Literals],
            Expressions.Registers, Expressions.Predicates, [.. Limits]), Expressions.StorageOf, Sink is not null);
    }

    private readonly IReadOnlyList<SourceBinding> _sources;
    private readonly List<string> _unsupported = [];
    private readonly List<Draft> _stages = [];

    private PlanBinder(IReadOnlyList<SourceBinding> sources)
    {
        _sources = sources;
        _stages.Add(new(_unsupported, false));
    }

    private Draft Current => _stages[^1];

    private ExpressionBinder Expressions => Current.Expressions;

    /// <exception cref="UnsupportedPlanException">Parts of the plan the engine does not run, all of them named.</exception>
    public static (Stage[] Stages, Schema Schema) Bind(LogicalPlan plan, IReadOnlyList<SourceBinding> sources)
    {
        PlanBinder binder = new(sources);
        Scope? result = binder.Node(plan);
        foreach (var (name, _, why) in result?.Columns ?? [])
        {
            if (why is not null) binder._unsupported.Add($"Result: {why}");
        }
        if (binder._unsupported.Count > 0 || result is null) throw new UnsupportedPlanException(binder._unsupported);
        // From the last stage back: each computes what the one after it reads.
        List<Stage> stages = [new(binder.Current.Pipeline([.. result.Columns.Select(static c => c.Register)]), null)];
        foreach (Draft draft in binder._stages.SkipLast(1).Reverse())
        {
            StageSink sink = draft.Sink!.Pruned(stages[0].Pipeline.Columns.Select(static c => c.Ordinal).ToHashSet());
            stages.Insert(0, new(draft.Pipeline(sink.Inputs), sink));
        }
        return ([.. stages], new Schema([.. result.Columns.Select(c => new Field(c.Name, ResultType(binder.Expressions.TypeOf(c.Register)), true))], null));
    }

    // Strings and binaries come out as views, whatever layout the source had.
    private static IArrowType ResultType(IArrowType type) => type switch
    {
        StringType => StringViewType.Default,
        BinaryType => BinaryViewType.Default,
        _ => type,
    };

    /// <summary>The columns of a node, its steps added after its input's; null below a node that is not supported.</summary>
    private Scope? Node(LogicalPlan plan)
    {
        switch (plan)
        {
            case LogicalPlan.Scan scan:
                return Scan(scan.source, scan.schema);

            case LogicalPlan.Empty empty:
                return new([.. empty.schema.Fields.Select(f => Column(f, "Empty", Expressions.Column))]);

            // Computed once for all nodes of its id (IR/SEMANTICS.md): no plan that runs has two of them yet, as none joins its inputs.
            case LogicalPlan.Shared shared:
                return Node(shared.input);

            case LogicalPlan.Filter filter:
            {
                if (Node(filter.input) is not { } input) return null;
                if (Expressions.BindPredicate(filter.predicate, input, "Filter") is { } predicate) Expressions.Steps.Add(new FilterStep(predicate));
                return input;
            }

            case LogicalPlan.Project project when project.projections.Any(static p => HasAggregate(p.Item2)):
                return Node(project.input) is { } rows ? Aggregation([], [.. project.projections.Select(static p => (p.Item1, p.Item2))], null, false, rows, "Project") : null;

            case LogicalPlan.GroupBy group:
            {
                if (Node(group.input) is not { } input) return null;
                (string, ScalarExpr)[] keys = [.. group.keys.Zip(IrOps.InferSchema(plan).Fields, static (key, field) => (field.Name, key))];
                return Aggregation(keys, [.. group.aggs.Select(static a => (a.Item1, a.Item2))], group.having?.Value, group.maintainOrder, input, "GroupBy");
            }

            case LogicalPlan.Sort sort:
                return Node(sort.input) is { } unsorted ? Sort([.. sort.orderings], unsorted) : null;

            case LogicalPlan.Project project:
                return Node(project.input) is { } projected
                    ? new([.. project.projections.Select(p => (p.Item1, Expressions.Bind(p.Item2, projected, "Project"), (string?)null))])
                    : null;

            case LogicalPlan.WithColumns with:
            {
                if (Node(with.input) is not { } input) return null;
                List<(string Name, int Register, string? WhyNot)> columns = [.. input.Columns];
                foreach (var (name, expression) in with.columns)
                {
                    var column = (name, Expressions.Bind(expression, input, "WithColumns"), (string?)null);
                    int at = columns.FindIndex(c => c.Name == name);
                    if (at < 0) columns.Add(column);
                    else columns[at] = column;
                }
                return new(columns);
            }

            case LogicalPlan.Rename rename:
            {
                if (Node(rename.input) is not { } input) return null;
                Dictionary<string, string> names = rename.existingNames.Zip(rename.newNames).ToDictionary(static n => n.First, static n => n.Second);
                return new([.. input.Columns.Select(c => c with { Name = names.GetValueOrDefault(c.Name, c.Name) })]);
            }

            case LogicalPlan.Limit limit:
            {
                if (Node(limit.input) is not { } input) return null;
                LimitStep step = new(limit.offset, limit.count, Current.Limits.Count);
                Expressions.Steps.Add(step);
                Current.Limits.Add(step.Start);
                return input;
            }

            default:
                // What is beneath it is looked at too, for its own parts.
                foreach (LogicalPlan input in LogicalPlanOps.getInputs(plan)) _ = Node(input);
                _unsupported.Add($"{Name(plan)}: the operator");
                return null;
        }
    }

    /// <summary>The next stage, over what the current one gathers.</summary>
    private void Follow(StageSink sink)
    {
        Current.Sink = sink;
        _stages.Add(new(_unsupported, true));
    }

    /// <summary>The groups of the rows by <paramref name="keys"/> (none: one group), <paramref name="inOrder"/> of first appearance or in any, as the keys, then <paramref name="results"/>: expressions over aggregates.</summary>
    private Scope Aggregation((string Name, ScalarExpr Value)[] keys, (string Name, ScalarExpr Value)[] results, ScalarExpr? having, bool inOrder, Scope input, string node)
    {
        ExpressionBinder before = Expressions;
        int[] keyRegisters = [.. keys.Select(k => before.Bind(k.Value, input, node))];
        List<Aggregate> aggregates = [];
        ScalarExpr?[] over = [.. results.Select(r => OverAggregates(r.Value, input, aggregates, node))];
        ScalarExpr? kept = having is null ? null : OverAggregates(having, input, aggregates, node);
        Follow(new AggregateSink([.. keyRegisters.Where(static r => r != ExpressionBinder.None).Select(r => new GroupKey(r, before.TypeOf(r), before.StorageOf(r)))], [.. aggregates], inOrder));

        List<(string, int, string?)> columns = [.. keys.Zip(keyRegisters, (key, register) =>
            (key.Name, register == ExpressionBinder.None ? register : Current.Read(Expressions.Column(before, register)), (string?)null))];
        Scope computed = new([.. aggregates.Select((a, i) => (AggregateName(i), Current.Read(Expressions.Column(a)), (string?)null))]);
        if (kept is not null && Expressions.BindPredicate(kept, computed, node) is { } predicate) Expressions.Steps.Add(new FilterStep(predicate));
        columns.AddRange(results.Zip(over, (result, e) => (result.Name, e is null ? ExpressionBinder.None : Expressions.Bind(e, computed, node), (string?)null)));
        return new(columns);
    }

    // The columns an expression over aggregates reads them as.
    private static string AggregateName(int number) => $"aggregate {number}";

    /// <summary>
    /// An expression with its aggregates bound (equal ones once, into <paramref name="aggregates"/>) and read as columns;
    /// null when one of them, or what is beside them, is not supported (noted).
    /// </summary>
    private ScalarExpr? OverAggregates(ScalarExpr expression, Scope input, List<Aggregate> aggregates, string node)
    {
        bool supported = true;
        ScalarExpr over = Map(expression);
        return supported ? over : null;

        ScalarExpr Map(ScalarExpr e)
        {
            switch (e)
            {
                case ScalarExpr.Aggregation a:
                {
                    if (Expressions.Aggregate(a, input, node) is not { } aggregate)
                    {
                        supported = false;
                        return e;
                    }
                    int known = aggregates.FindIndex(x => x.Input == aggregate.Input && x.Kind.Equals(aggregate.Kind));
                    if (known < 0)
                    {
                        known = aggregates.Count;
                        aggregates.Add(aggregate);
                    }
                    return ScalarExpr.NewColumn(AggregateName(known));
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

        void Note(string part)
        {
            if (!_unsupported.Contains(part)) _unsupported.Add(part);
        }
    }

    /// <summary>Whether an aggregate in an expression is one of other rows than its node's (a window's, a subquery's), or orders them.</summary>
    private static bool ReadsRowsItsOwnWay(ScalarExpr e) => e is ScalarExpr.Window or ScalarExpr.Subquery or ScalarExpr.SortBy or ScalarExpr.Slice or ScalarExpr.Udf or ScalarExpr.OuterColumn;

    /// <summary>Whether an expression aggregates the rows of its node.</summary>
    private static bool HasAggregate(ScalarExpr e) => e is ScalarExpr.Aggregation || !ReadsRowsItsOwnWay(e) && ScalarExprOps.children(e).Any(HasAggregate);

    private Scope Sort(SortOrder[] orderings, Scope input)
    {
        if (orderings.Length == 0) return input;
        ExpressionBinder before = Expressions;
        List<(SortedColumn, SortKey)> keys = [];
        foreach (SortOrder order in orderings)
        {
            int key = before.Bind(order.Expr, input, "Sort");
            if (key != ExpressionBinder.None) keys.Add((Column(key), new(order.Descending, !order.NullsLast)));
        }
        // A column a name has no register for stays without one.
        int[] carried = [.. input.Columns.Where(static c => c.Register != ExpressionBinder.None).Select(static c => c.Register).Distinct()];
        Follow(new SortSink([.. carried.Select(Column)], [.. keys]));
        Dictionary<int, int> now = carried.ToDictionary(static r => r, r => Current.Read(Expressions.Column(before, r)));
        return new([.. input.Columns.Select(c => c with { Register = now.GetValueOrDefault(c.Register, ExpressionBinder.None) })]);

        SortedColumn Column(int register) => new(register, ResultType(before.TypeOf(register)));
    }

    private Scope? Scan(LogicalPlanSource slot, LogicalSchema schema)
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
        Current.Source = source; // the operators run so far have one input: there is one scan
        Dictionary<string, int> ordinals = source.Schema.Fields.Select(static (f, i) => (f.Name, i)).ToDictionary();
        return new([.. schema.Fields.Select(f => !ordinals.ContainsKey(f.Name)
            ? (f.Name, ExpressionBinder.None, $"Scan: the source '{source.Name}' has no column '{f.Name}'")
            : Column(f, "Scan", (name, type) =>
        {
            int register = Expressions.Column(name, type);
            Current.Columns.Add(new(ordinals[name], name, type, register));
            return register;
        }))]);
    }

    private static (string, int, string?) Column(LogicalField field, string node, Func<string, IArrowType, int> register) =>
        field.DataType is LogicalType.Arrow { arrowType: var type } && StorageTypes.TryOf(type) is not null
            ? (field.Name, register(field.Name, ValueTypes.ValueType(type)), null)
            : (field.Name, ExpressionBinder.None, $"{node} column '{field.Name}' of type {field.DataType.Display}");

    // The nodes the engine does not run, named without their text (a union's own text fails under Native AOT).
    private static string Name(LogicalPlan plan) => plan switch
    {
        LogicalPlan.Join => "Join",
        LogicalPlan.JoinAsOf => "JoinAsOf",
        LogicalPlan.Lateral => "Lateral",
        LogicalPlan.GroupingSets => "GroupingSets",
        LogicalPlan.Distinct => "Distinct",
        LogicalPlan.Explode => "Explode",
        LogicalPlan.Unpivot => "Unpivot",
        LogicalPlan.Union => "Union",
        LogicalPlan.WithRowIndex => "WithRowIndex",
        LogicalPlan.Reverse or { IsReverse: true } => "Reverse",
        LogicalPlan.SkipLast => "SkipLast",
        LogicalPlan.HorizontalConcat => "HorizontalConcat",
        _ => "An unknown node",
    };
}
