using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;

namespace Kaminari.Inazuma;

/// <summary>
/// A plan of the query compiler's IR compiled for this engine: every type fixed and every expression bound to
/// precompiled kernels before the first row is read. Immutable: it may be run many times, also at once.
/// </summary>
internal sealed class CompiledQuery
{
    private readonly Pipeline _pipeline;
    private readonly EngineOptions _options;

    private CompiledQuery(Pipeline pipeline, Schema schema, EngineOptions options) => (_pipeline, Schema, _options) = (pipeline, schema, options);

    /// <summary>The result's columns (strings as views).</summary>
    public Schema Schema { get; }

    /// <summary>Compiles <paramref name="plan"/>, whose scans read <paramref name="sources"/> by slot (tables that are <see cref="IBatchSource"/>s).</summary>
    /// <exception cref="UnsupportedPlanException">Parts of the plan the engine does not run, all of them named.</exception>
    public static CompiledQuery Create(LogicalPlan plan, IReadOnlyList<SourceBinding> sources, EngineOptions? options = null)
    {
        options ??= EngineOptions.Default;
        if (options.BlockRows <= 0 || options.BlockRows % 64 != 0) throw new ArgumentException("A block has a multiple of 64 rows.", nameof(options));
        var (pipeline, schema) = PlanBinder.Bind(plan, sources);
        return new(pipeline, schema, options);
    }

    /// <summary>Runs the query: its rows as a stream of batches, which the caller disposes, as the stream.</summary>
    public IArrowArrayStream Execute() => new ResultStream(_pipeline, Schema, _options);
}
