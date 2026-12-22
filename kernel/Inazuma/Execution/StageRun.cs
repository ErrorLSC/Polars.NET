using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// One run of a <see cref="Stage"/>, driven step by step by one consumer. With one thread the rows go block by block
/// into what takes them. With more, runs of rows are worked through side by side, ahead of the consumer, which is one of
/// the threads: each fills a batch of its own, handed on in order (<see cref="IOrderedSink"/>), or gathers apart, all
/// of it merged at the end (<see cref="IPartialGathering"/>).
/// </summary>
internal sealed class StageRun : IDisposable
{
    private readonly Stage _stage;
    private readonly EngineOptions _options;
    private readonly StageInput _input;
    private readonly IOrderedSink? _ordered; // takes the rows in order; null: they are gathered apart
    private readonly Lock _merging = new();
    private IGathering? _gathering; // all of it when rows go there in order, else what was merged so far
    private readonly Worker? _worker; // the one thread's
    private readonly OrderedQueue<RecordBatch?>? _ahead; // the threads'
    private readonly ConcurrentBag<Lane> _lanes = []; // those not at work
    private bool _more = true;
    private ExceptionDispatchInfo? _failedRead;
    private volatile bool _stopped;

    /// <param name="stage">The stage.</param>
    /// <param name="gathered">What the stage before gathered, this one's from now on.</param>
    /// <param name="result">Takes the rows of a stage that gathers none.</param>
    /// <param name="options">How to work.</param>
    public StageRun(Stage stage, IRowBlocks? gathered, IOrderedSink result, EngineOptions options)
    {
        (_stage, _options, _input) = (stage, options, new(stage.Pipeline, gathered));
        // A limit counts rows in order, and a few rows are not worth a thread.
        bool alone = options.Workers == 1 || stage.Pipeline.Limits.Length > 0 || stage.Sink is { OneThread: true } || gathered is { Rows: var rows } && rows <= options.BlockRows;
        if (alone || stage.Sink is { Merges: false }) _gathering = stage.Sink?.Start();
        _ordered = stage.Sink is null ? result : _gathering as IOrderedSink;
        if (alone) _worker = new(stage.Pipeline, options);
        else _ahead = new(2 * options.Workers, options.Workers, help: true, opened: stage.Sink is not null, dropped: static piece => piece?.Dispose());
    }

    /// <summary>Works on through the rows; false when there are none left, or no more are needed.</summary>
    /// <remarks>
    /// The token is looked at here, between steps, and by the source: never by the rows worked on ahead, whose failure
    /// a later read, with a token of its own, would meet.
    /// </remarks>
    public ValueTask<bool> StepAsync(bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _worker is null ? StepAheadAsync(async, cancellationToken) : StepAloneAsync(_worker, async, cancellationToken);
    }

    private async ValueTask<bool> StepAloneAsync(Worker worker, bool async, CancellationToken cancellationToken)
    {
        if (worker.Finished || await _input.NextAsync(_options.BlockRows, async, cancellationToken).ConfigureAwait(false) is not { } block) return false;
        try
        {
            worker.Run(block.Rows.Blocks, block.Start, block.Length, (IBlockSink?)_gathering ?? _ordered!);
        }
        finally
        {
            block.Rows.Release();
        }
        return !worker.Finished;
    }

    private async ValueTask<bool> StepAheadAsync(bool async, CancellationToken cancellationToken)
    {
        while (_more && _ahead!.HasRoom)
        {
            Morsel? next = null;
            try
            {
                next = await _input.NextAsync(_options.MorselRows, async, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (!cancellationToken.IsCancellationRequested)
            {
                _failedRead = ExceptionDispatchInfo.Capture(e); // the rows before it come first, or their failure
            }
            if (next is { } morsel) _ahead.Fork(() => Run(morsel));
            else _more = false;
        }
        if (_ahead!.Count == 0)
        {
            _failedRead?.Throw();
            return false;
        }
        if (await _ahead.TakeAsync(async).ConfigureAwait(false) is { } piece) _ordered!.Append(piece);
        return true;
    }

    /// <summary>What a thread works with, from one run of rows to the next.</summary>
    private sealed class Lane(Worker worker, IBlockSink sink) : IDisposable
    {
        public Worker Worker => worker;

        /// <summary>A <see cref="BlockAppender"/>, or a gathering of its own.</summary>
        public IBlockSink Sink { get; set; } = sink;

        public void Dispose()
        {
            worker.Dispose();
            (Sink as IDisposable)?.Dispose();
        }
    }

    // On any thread: the rows of a morsel as a batch when they are handed on in order (null: none are left of it).
    private RecordBatch? Run(Morsel morsel)
    {
        try
        {
            if (!_lanes.TryTake(out Lane? lane)) lane = new(new(_stage.Pipeline, _options), Apart());
            try
            {
                for (int done = 0; done < morsel.Length && !_stopped; done += _options.BlockRows)
                {
                    lane.Worker.Run(morsel.Rows.Blocks, morsel.Start + done, Math.Min(_options.BlockRows, morsel.Length - done), lane.Sink);
                }
                RecordBatch? piece = null;
                if (lane.Sink is BlockAppender rows) piece = rows.Rows > 0 ? rows.Take() : null;
                else if (((IPartialGathering)lane.Sink).Rows > _options.RowsApart) Merge(lane);
                _lanes.Add(lane);
                return piece;
            }
            catch
            {
                lane.Dispose(); // it holds a part of these rows
                throw;
            }
        }
        finally
        {
            morsel.Rows.Release();
        }
    }

    private IBlockSink Apart() => _ordered is not null ? new BlockAppender(_ordered.Schema) : _stage.Sink!.Start();

    // What a lane gathered goes to what is merged already, so that the threads together hold little more than one would.
    private void Merge(Lane lane)
    {
        lock (_merging)
        {
            if (_gathering is null)
            {
                _gathering = (IGathering)lane.Sink;
                lane.Sink = Apart();
            }
            else
            {
                ((IPartialGathering)_gathering).Merge((IPartialGathering)lane.Sink);
            }
        }
    }

    /// <summary>What the stage gathered, once <see cref="StepAsync"/> found its end.</summary>
    public IRowBlocks Finish()
    {
        if (_worker is null && _ordered is null) MergeLanes();
        _gathering ??= _stage.Sink!.Start(); // there was no row
        IRowBlocks rows = _gathering.Finish();
        _gathering = null;
        return rows;
    }

    // Two and two side by side, then two and two of those: with many groups in each lane the merging is most of the work.
    private void MergeLanes()
    {
        if (_gathering is null && _lanes.TryPeek(out Lane? first)) Merge(first);
        IPartialGathering[] parts = [.. _gathering is IPartialGathering merged ? [merged] : (IPartialGathering[])[], .. _lanes.Select(static l => (IPartialGathering)l.Sink)];
        for (int apart = 1; apart < parts.Length; apart *= 2)
        {
            int pairs = (parts.Length - apart + 2 * apart - 1) / (2 * apart), distance = apart;
            WorkGroup.For(0, pairs, _options.Workers, p => parts[2 * distance * p].Merge(parts[2 * distance * p + distance]));
        }
    }

    public void Dispose()
    {
        _stopped = true;
        _ahead?.Dispose(); // no thread is at work after it
        foreach (Lane lane in _lanes) lane.Dispose();
        _lanes.Clear();
        _worker?.Dispose();
        _gathering?.Dispose();
        _gathering = null;
        _input.Dispose();
    }
}
