using Apache.Arrow;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma;

/// <summary>
/// A plan of the query compiler's IR compiled for this engine: every type fixed and every expression bound to
/// precompiled kernels before the first row is read. Immutable: it may be run many times, also at once.
/// </summary>
internal sealed class CompiledQuery
{
    private readonly Stage[] _stages;
    private readonly EngineOptions _options;
    private readonly IBatchSource[] _tables;

    private CompiledQuery(Stage[] stages, Schema schema, EngineOptions options, IBatchSource[] tables, int[] leansOn, int merged, int grouped, int numbered) =>
        (_stages, Schema, _options, _tables, LeansOn, Merged, Grouped, Numbered) = (stages, schema, options, tables, leansOn, merged, grouped, numbered);

    /// <summary>
    /// The slots of the sources each run reads in the order they say, ascending: those given with the plan, and those whose order a join
    /// that merges its inputs, a grouping done as its rows come, or a sort left out for them leans on (the engine's own choice, where
    /// the options do not refuse it: a table that says an order is leaned on without the plan asking).
    /// </summary>
    public IReadOnlyList<int> LeansOn { get; }

    /// <summary>How many joins merge their inputs: every one that can, unless <see cref="EngineOptions.Merge"/> refuses it.</summary>
    public int Merged { get; }

    /// <summary>How many groupings are done as their rows come: every one that can be, unless <see cref="EngineOptions.Group"/> refuses it.</summary>
    public int Grouped { get; }

    /// <summary>How many numberings of values there are by which aggregates of the rows of one value each find their states (a PIVOT's): one for all that test the same expressions.</summary>
    public int Numbered { get; }

    /// <summary>Whether the plan reads the clock: it is compiled as of the time it was compiled at, so a run at another time is another query.</summary>
    public bool ReadsClock { get; private init; }

    private PlanReads? Reads { get; init; }

    /// <summary>
    /// The plan as people read it: its steps, and what is read of each table. Of a query compiled for it (<see cref="EngineOptions.Explains"/>).
    /// </summary>
    /// <param name="above">What the plan is of, in a line above it; null: nothing is said.</param>
    public string Explain(string? above = null) => (Reads ?? throw new InvalidOperationException("The query was not compiled for a text of its plan (EngineOptions.Explains).")).Text(above);

    /// <summary>The result's columns (strings as views).</summary>
    public Schema Schema { get; }

    /// <summary>Compiles <paramref name="plan"/>, whose scans read <paramref name="sources"/> by slot (tables that are <see cref="IBatchSource"/>s).</summary>
    /// <param name="plan">The plan.</param>
    /// <param name="sources">The sources, by slot.</param>
    /// <param name="options">How the engine works through the rows; null: <see cref="EngineOptions.Default"/>.</param>
    /// <param name="inOrder">
    /// The slots of the sources whose said order (<see cref="ISourceOrdering"/>) the plan leans on, as the optimizer gives them with it
    /// (<c>SqlFrontend.Plan</c>, for these very sources): each run reads them with that order checked (<see cref="SourceRead.InOrder"/>), and fails where it does not hold.
    /// </param>
    /// <param name="round">The source that has other rows each time the plan is run (<see cref="Execute(EngineOptions, LastingStages)"/>); null: none.</param>
    /// <exception cref="UnsupportedPlanException">Parts of the plan the engine does not run, all of them named.</exception>
    /// <exception cref="ArgumentException">A source of <paramref name="inOrder"/> is none of the plan's tables, or says no order.</exception>
    public static CompiledQuery Create(LogicalPlan plan, IReadOnlyList<SourceBinding> sources, EngineOptions? options = null, IReadOnlyCollection<int>? inOrder = null, IBatchSource? round = null)
    {
        options ??= EngineOptions.Default;
        if (options.BlockRows <= 0 || options.BlockRows % 64 != 0) throw new ArgumentException("A block has a multiple of 64 rows.", nameof(options));
        if (options.MorselRows <= 0 || options.MorselRows % options.BlockRows != 0) throw new ArgumentException("A morsel has whole blocks.", nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegative(options.Threads, nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.GroupRows, nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.RunRows, nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegative(options.GroupAhead, nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegative(options.MergeAhead, nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.AheadBytes, nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegative(options.RunPairs, nameof(options));
        return Depth.guarded(FuncConvert.FromFunc(Bound));

        CompiledQuery Bound()
        {
            Depth.check();
            LogicalPlanOps.expectDepth(plan);
            // The clock is read once, for the plans of a recursion too.
            bool readsClock = IrOps.ReadsClock(plan) || sources.Any(static s => s is SourceBinding.Table { source: RecursiveTable recursion } && ReadsClock(recursion));
            if (readsClock)
            {
                options = options with { Now = options.Now ?? DateTimeOffset.UtcNow };
                plan = IrOps.AtTime(plan, options.Now.Value);
            }
            using IDisposable schemas = Kaminari.Samidare.SqlFrontend.EnterSchemaCache(); // what binds a node asks for the schemas of those beneath it
            // (A recursion runs plans of its own, with the same options.)
            if (sources.Any(static s => s is SourceBinding.Table { source: RecursiveTable }))
                sources = [.. sources.Select(s => s is SourceBinding.Table { source: RecursiveTable recursion } ? SourceBinding.NewTable(new RecursiveBatchSource(recursion, options)) : s)];
            if (options.LateColumns && round is null && LateColumns.Of(plan, sources, inOrder, options) is var (later, rows)) (plan, sources) = (later, [.. sources, SourceBinding.NewTable(rows)]);
            PlanReads? reads = options.Explains ? new(sources) : null;
            var (stages, schema) = PlanBinder.Bind(plan, sources, options.Build, inOrder, options.Merge != false, options.Group != false, out int[] leaned, out int merged, out int grouped, out int numbered, threads: options.Workers > 1, round, reads);
            return new(stages, schema, options, [.. sources.Select(static s => (s as SourceBinding.Table)?.source).OfType<IBatchSource>()], leaned, merged, grouped, numbered) { ReadsClock = readsClock, Reads = reads };
        }

        static bool ReadsClock(RecursiveTable recursion) => ((RecursionPart[])[recursion.Seed, recursion.Step]).Any(static part =>
            IrOps.ReadsClock(part.Plan) || part.Sources.Any(static s => s is SourceBinding.Table { source: RecursiveTable inner } && ReadsClock(inner)));
    }

    /// <summary>Runs the query: its rows as a stream of batches, which the caller disposes, as the stream.</summary>
    public IBatchStream Execute() => HeldTables.During(_tables, () => new ResultStream(_stages, Schema, OfRun(_options)));

    /// <summary>One of several runs, one after another, of a plan that reads a round: what does not hang on it is worked out by the first and kept in <paramref name="lasting"/>; null: this is the only one.</summary>
    public IBatchStream Execute(EngineOptions options, LastingStages? lasting = null) => HeldTables.During(_tables, () => new ResultStream(_stages, Schema, OfRun(options), lasting: lasting));

    private static EngineOptions OfRun(EngineOptions options) => QueryMemory.Of(options) is { } memory ? options with { Memory = memory, MostHeld = memory.End } : options;

    /// <summary>What such runs keep, with nothing in it yet.</summary>
    public LastingStages Lasting(IBatchSource round) => new(_stages, round);
}
