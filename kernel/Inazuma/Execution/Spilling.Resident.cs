using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Grouping;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// The partitions of a join's build side that are read back into memory before most of the rows that probe have come: those of these partitions are joined as they come, and never written. The first rows tell
/// which partitions are worth it: those that most rows look in, for the room they take; a key that very many rows have is so in memory, as a rule.
/// </summary>
/// <param name="join">The join.</param>
/// <param name="options">How to work.</param>
internal sealed class ResidentPartitions(SpilledJoin join, EngineOptions options) : IDisposable
{
    /// <summary>The rows after which some are looked at, first to choose the partitions and then to join those of them.</summary>
    private const int Rows = 1 << 20;

    /// <summary>The part of the memory that so many rows take at most.</summary>
    private const int Share = 32;

    /// <summary>How many times the memory of the partitions' rows is taken at most as their table is made, beside all else that is held.</summary>
    private const int Making = 6;

    private readonly QueryMemory _memory = options.Memory!;
    private List<RecordBatch> _rows = []; // to be joined
    private BatchesEntry? _joining; // those being joined
    private LastingStages? _table;

    /// <summary>The partitions, by number; null: not chosen yet.</summary>
    public bool[]? Taken { get; private set; }

    /// <summary>Whether so many rows are to be looked at now.</summary>
    public bool Asks(RowGatherer rows) => (Taken is null || _table is not null) && (rows.Count >= _memory.PieceRows * (Rows / 65536) || rows.Bytes >= _memory.Most / Share);

    /// <summary>Whether there are rows to join.</summary>
    public bool HasRows => _rows.Count > 0;

    /// <summary>Writes the rows of <paramref name="pieces"/>, but for those of the partitions in memory, which are kept to be joined.</summary>
    public void Write(PartitionedRuns runs, List<RecordBatch> pieces, int[] keysAt, IArrowType[] types, int threads)
    {
        var orders = new PartitionOrder?[pieces.Count];
        var parts = new PartitionedBatch?[pieces.Count];
        var direct = new RecordBatch?[pieces.Count];
        try
        {
            WorkGroup.For(0, orders.Length, threads, p => orders[p] = new(pieces[p], keysAt, types));
            Taken ??= Choose([.. orders.OfType<PartitionOrder>()]);
            WorkGroup.For(0, parts.Length, threads, p =>
            {
                PartitionOrder order = orders[p]!;
                if (_table is not null && order.Without(Taken) is { Length: > 0 } gone) direct[p] = ArrowTake.Take(pieces[p], gone);
                parts[p] = new(pieces[p], order);
            });
            runs.Write([.. parts.OfType<PartitionedBatch>()], threads);
            _rows.AddRange(direct.OfType<RecordBatch>());
            System.Array.Clear(direct);
        }
        finally
        {
            foreach (PartitionOrder? order in orders) order?.Dispose();
            foreach (PartitionedBatch? part in parts) part?.Dispose();
            foreach (RecordBatch? batch in direct) batch?.Dispose();
        }
    }

    private bool[] Choose(PartitionOrder[] first)
    {
        PartitionedRuns built = join.Built.Runs;
        var taken = new bool[KeyGroups.Partitions];
        long[] rows = [.. Enumerable.Range(0, taken.Length).Select(p => first.Sum(o => (long)o.Starts[p + 1] - o.Starts[p]))];
        long[] bytes = [.. built.Bytes];
        long left = Math.Min(_memory.Lot(SpilledJoin.More), _memory.Room / Making);
        foreach (int p in Enumerable.Range(0, taken.Length).Where(p => rows[p] > 0).OrderByDescending(p => (double)rows[p] / Math.Max(1, bytes[p])))
        {
            if (bytes[p] > left) continue;
            left -= bytes[p];
            taken[p] = true;
        }
        if (!taken.Contains(true)) return taken;
        // Neighbours are read together.
        PartitionedEntry entry = new(built, [.. Enumerable.Range(0, taken.Length).Where(p => taken[p] && (p == 0 || !taken[p - 1])).SelectMany(p => built.Of(p, System.Array.IndexOf(taken, false, p) is >= 0 and var end ? end : taken.Length))]);
        using StageRun run = new(join.Building(entry), [], null, options);
        while (DualMode.Sync(run.StepAsync(async: false, CancellationToken.None)))
        {
        }
        IRowBlocks table = run.Finish(CancellationToken.None);
        _table = new(join.ByTable(entry), new SharedRows(table, table.Rows));
        if (_memory.Watch is { } watch) Interlocked.Increment(ref watch.Resident);
        return taken;
    }

    /// <summary>The join of the rows there are, which are the result's from now on; null: there are none.</summary>
    public IBatchStream? Join()
    {
        if (_rows.Count == 0) return null;
        _joining?.Dispose();
        _joining = new(_rows);
        _rows = [];
        return new ResultStream(join.ByTable(_joining), join.Schema, options, lasting: _table);
    }

    public void Dispose()
    {
        foreach (RecordBatch batch in _rows) batch.Dispose();
        _rows.Clear();
        _joining?.Dispose();
        _table?.Dispose();
        _table = null;
    }
}

/// <summary>Batches in memory, read once, each its reader's then; those not read stay this one's.</summary>
internal sealed record BatchesEntry(List<RecordBatch> Batches) : BatchEntry, IDisposable
{
    public override IBatchStream Open(EngineOptions options) => new Stream(this);

    private int _next;

    public void Dispose()
    {
        while (_next < Batches.Count) Batches[_next++].Dispose();
    }

    private sealed class Stream(BatchesEntry rows) : IBatchStream
    {
        public Schema Schema { get; } = rows.Batches[0].Schema;

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => rows._next < rows.Batches.Count ? rows.Batches[rows._next++] : null;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public void Dispose() => rows.Dispose();
    }
}
