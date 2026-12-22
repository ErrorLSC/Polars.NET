using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// Turns a plan into a <see cref="Pipeline"/>: names into registers, expressions into programs. Projections and renames
/// only say which register a name is. Everything the engine does not run is collected, then refused at once.
/// </summary>
internal sealed class PlanBinder
{
    private readonly IReadOnlyList<SourceBinding> _sources;
    private readonly List<string> _unsupported = [];
    private readonly ExpressionBinder _expressions;
    private readonly List<SourceColumn> _columns = [];
    private readonly List<(long Skip, long Take)> _limits = [];
    private IBatchSource? _source;

    private PlanBinder(IReadOnlyList<SourceBinding> sources)
    {
        _sources = sources;
        _expressions = new(_unsupported);
    }

    /// <exception cref="UnsupportedPlanException">Parts of the plan the engine does not run, all of them named.</exception>
    public static (Pipeline Pipeline, Schema Schema) Bind(LogicalPlan plan, IReadOnlyList<SourceBinding> sources)
    {
        PlanBinder binder = new(sources);
        Scope? result = binder.Node(plan);
        foreach (var (name, _, why) in result?.Columns ?? [])
        {
            if (why is not null) binder._unsupported.Add($"Result: {why}");
        }
        if (binder._unsupported.Count > 0 || result is null) throw new UnsupportedPlanException(binder._unsupported);
        ExpressionBinder expressions = binder._expressions;
        int[] output = [.. result.Columns.Select(static c => c.Register)];
        Pipeline pipeline = Pipeline.Pruned(new(binder._source, [.. binder._columns], [.. expressions.Steps], output, [.. expressions.Literals],
            expressions.Registers, expressions.Predicates, [.. binder._limits]), expressions.StorageOf);
        return (pipeline, new Schema([.. result.Columns.Select(c => new Field(c.Name, ResultType(expressions.TypeOf(c.Register)), true))], null));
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
                return new([.. empty.schema.Fields.Select(f => Column(f, "Empty", _expressions.Column))]);

            // Every Shared node of an id has an equal input: each is computed where it stands.
            case LogicalPlan.Shared shared:
                return Node(shared.input);

            case LogicalPlan.Filter filter:
            {
                if (Node(filter.input) is not { } input) return null;
                if (_expressions.BindPredicate(filter.predicate, input, "Filter") is { } predicate) _expressions.Steps.Add(new FilterStep(predicate));
                return input;
            }

            case LogicalPlan.Project project:
                return Node(project.input) is { } projected
                    ? new([.. project.projections.Select(p => (p.Item1, _expressions.Bind(p.Item2, projected, "Project"), (string?)null))])
                    : null;

            case LogicalPlan.WithColumns with:
            {
                if (Node(with.input) is not { } input) return null;
                List<(string Name, int Register, string? WhyNot)> columns = [.. input.Columns];
                foreach (var (name, expression) in with.columns)
                {
                    var column = (name, _expressions.Bind(expression, input, "WithColumns"), (string?)null);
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
                LimitStep step = new(limit.offset, limit.count, _limits.Count);
                _expressions.Steps.Add(step);
                _limits.Add(step.Start);
                return input;
            }

            default:
                // What is beneath it is looked at too, for its own parts.
                foreach (LogicalPlan input in LogicalPlanOps.getInputs(plan)) _ = Node(input);
                _unsupported.Add($"{Name(plan)}: the operator");
                return null;
        }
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
        _source = source; // the operators run so far have one input: there is one scan
        Dictionary<string, int> ordinals = source.Schema.Fields.Select(static (f, i) => (f.Name, i)).ToDictionary();
        return new([.. schema.Fields.Select(f => !ordinals.ContainsKey(f.Name)
            ? (f.Name, ExpressionBinder.None, $"Scan: the source '{source.Name}' has no column '{f.Name}'")
            : Column(f, "Scan", (name, type) =>
        {
            int register = _expressions.Column(name, type);
            _columns.Add(new(ordinals[name], name, type, register));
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
        LogicalPlan.GroupBy => "GroupBy",
        LogicalPlan.GroupingSets => "GroupingSets",
        LogicalPlan.Sort => "Sort",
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
