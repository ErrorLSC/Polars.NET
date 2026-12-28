using Apache.Arrow;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// The rows up to a limit where more comes behind it: stages of their own, in which the limit is the last thing to leave rows out, so that
/// the threads work ahead of it and it is counted in order (<see cref="StageRun"/>). The pipeline behind enters its stage with the rows they
/// give, some at a time, and is run by the threads as if they were a source's. What the threads hold ahead of it is bounded
/// (<see cref="EngineOptions.AheadBytes"/>); closed early, they stop.
/// </summary>
/// <param name="Input">The stages.</param>
/// <param name="InputSchema">Their columns: those the reading pipeline has, in its order.</param>
internal sealed record LimitedInput(Stage[] Input, Schema InputSchema) : BatchEntry
{
    public override IBatchStream Open(EngineOptions options) => new ResultStream(Input, InputSchema, options, feeds: true, new(options.AheadBytes));
}
