using Apache.Arrow;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// The rows up to a limit where more comes behind it: stages of their own, in which the limit is the last thing to leave rows out, so that
/// the threads work ahead of it and it is counted in order (<see cref="StageRun"/>). The pipeline behind enters its stage with the rows they
/// give, some at a time, and is run by the threads as if they were a source's.
/// </summary>
/// <param name="Input">The stages.</param>
/// <param name="InputSchema">Their columns: those the reading pipeline has, in its order.</param>
internal sealed record LimitedInput(Stage[] Input, Schema InputSchema) : StageEntry
{
    public override IStageEntry Start(EngineOptions options) => new LimitedRows(this, options);
}

/// <summary>One run of a <see cref="LimitedInput"/>. What its threads hold ahead of the reader is bounded (<see cref="EngineOptions.AheadBytes"/>); closed early, they stop.</summary>
internal sealed class LimitedRows(LimitedInput limited, EngineOptions options) : IStageEntry
{
    private readonly BatchReaders _readers = new();
    private readonly ResultStream _input = new(limited.Input, limited.InputSchema, options, feeds: true, new(options.AheadBytes));

    public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
    {
        if (await _input.ReadAsync(async, cancellationToken).ConfigureAwait(false) is not { } batch) return null;
        ArrowBlocks blocks = _readers.Rent();
        try
        {
            blocks.Open(batch, views: true);
            return new(blocks, batch.Length, batch) { Readers = _readers };
        }
        catch
        {
            _readers.Return(blocks);
            batch.Dispose();
            throw;
        }
    }

    public void Dispose()
    {
        _input.Dispose();
        _readers.Dispose();
    }
}
