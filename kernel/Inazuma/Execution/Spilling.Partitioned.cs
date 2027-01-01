using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Grouping;

namespace Kaminari.Inazuma.Execution;

/// <summary>Rows in memory in the order of the partitions of their keys (<see cref="KeyGroups.Partitions"/>), those of one as they came.</summary>
internal interface IPartitionedPiece
{
    /// <summary>Where each partition starts among the rows, and behind the last one how many there are.</summary>
    ReadOnlySpan<int> Starts { get; }

    /// <summary>The bytes of the rows, about.</summary>
    long Bytes { get; }

    /// <summary>The <paramref name="length"/> rows from <paramref name="start"/> on as blocks of the columns they are written in; from any thread.</summary>
    void Blocks(int start, int length, BlockScratch scratch, Span<ColumnBlock> columns);
}

/// <summary>Which rows of a batch are in each partition of their keys: their numbers partition by partition, and where each begins.</summary>
internal sealed class PartitionOrder : IDisposable
{
    private readonly NativeArray<int> _order;
    private int _rows;

    /// <param name="batch">The rows, which stay the caller's.</param>
    /// <param name="keysAt">Which of their columns are the keys.</param>
    /// <param name="types">The types the keys are compared as: rows of equal keys are in one partition, of any batch.</param>
    public PartitionOrder(RecordBatch batch, int[] keysAt, IArrowType[] types)
    {
        _order = new(Math.Max(1, _rows = batch.Length));
        if (batch.Length == 0) return;
        try
        {
            using ArrowBlocks blocks = new();
            using BlockScratch scratch = new();
            using KeyGroups hashing = new(keysAt.Length);
            blocks.Open(batch, views: true);
            hashing.Partition([.. keysAt.Select(k => blocks.Block(k, 0, batch.Length, scratch))], types, _order.AsSpan(0, _rows), Starts, scratch);
        }
        catch
        {
            _order.Dispose();
            throw;
        }
    }

    public int[] Starts { get; } = new int[KeyGroups.Partitions + 1];

    public ReadOnlySpan<int> Rows => _order.AsSpan(0, _rows);

    /// <summary>Leaves out the rows of the partitions <paramref name="taken"/>: their numbers.</summary>
    public int[] Without(bool[] taken)
    {
        List<int> gone = [];
        Span<int> order = _order.AsSpan(0, _rows);
        int kept = 0;
        for (int p = 0; p < taken.Length; p++)
        {
            Span<int> own = order[Starts[p]..Starts[p + 1]];
            Starts[p] = kept;
            if (taken[p]) gone.AddRange(own);
            else
            {
                own.CopyTo(order[kept..]);
                kept += own.Length;
            }
        }
        Starts[^1] = _rows = kept;
        return [.. gone];
    }

    public void Dispose() => _order.Dispose();
}

/// <summary>A batch of rows put in the order of the partitions of their keys.</summary>
internal sealed class PartitionedBatch : IPartitionedPiece, IDisposable
{
    private readonly int[] _starts = new int[KeyGroups.Partitions + 1];
    private readonly IRowBlocks _rows;

    /// <param name="batch">The rows, which stay the caller's.</param>
    /// <param name="keysAt">Which of their columns are the keys.</param>
    /// <param name="types">The types the keys are compared as: rows of equal keys are in one partition, of any batch.</param>
    public PartitionedBatch(RecordBatch batch, int[] keysAt, IArrowType[] types)
    {
        using PartitionOrder order = new(batch, keysAt, types);
        (_starts, Bytes, _rows) = Taken(batch, order);
    }

    /// <param name="batch">The rows, which stay the caller's.</param>
    /// <param name="order">Which of them, and where.</param>
    public PartitionedBatch(RecordBatch batch, PartitionOrder order) => (_starts, Bytes, _rows) = Taken(batch, order);

    private static (int[], long, IRowBlocks) Taken(RecordBatch batch, PartitionOrder order)
    {
        int[] all = [.. Enumerable.Range(0, batch.ColumnCount)];
        return (order.Starts, ArrowSizes.AboutBytes(batch) * order.Rows.Length / Math.Max(1, batch.Length), new TakenRows(batch, order.Rows, all, all));
    }

    /// <param name="batch">Rows that no key tells apart, which stay the caller's.</param>
    /// <param name="partition">The one partition they are all in.</param>
    public PartitionedBatch(RecordBatch batch, int partition)
    {
        _starts.AsSpan(partition + 1).Fill(batch.Length);
        Bytes = ArrowSizes.AboutBytes(batch);
        _rows = new KeptRows(ArrowBatches.SliceShared(batch.Schema, [.. batch.Arrays], 0, batch.Length));
    }

    public ReadOnlySpan<int> Starts => _starts;

    public long Bytes { get; }

    public void Blocks(int start, int length, BlockScratch scratch, Span<ColumnBlock> columns)
    {
        for (int c = 0; c < columns.Length; c++) columns[c] = _rows.Block(c, start, length, scratch);
    }

    public void Dispose() => _rows.Dispose();
}

/// <summary>
/// Rows in a file, run after run, each in the order of the partitions of their keys: those of some partitions are read without the others. Of a partition a run's rows come before the next one's,
/// each run's as they came.
/// </summary>
internal sealed class PartitionedRuns : IDisposable
{
    /// <summary>The bytes of a batch in the file, about.</summary>
    private const long BatchBytes = 1 << 20;

    /// <summary>The parts a run is written in, side by side: each of as many partitions.</summary>
    private const int Slices = 64;

    private const int Step = 2048;

    /// <summary>A batch: the rows of some partitions from <paramref name="Low"/> on, where each starts in it, and how many it has.</summary>
    private readonly record struct Part(SpilledBatch Batch, int Low, int[] Starts);

    private readonly Schema _schema;
    private readonly QueryMemory _memory;
    private readonly SpillFile _file;
    private readonly List<Part[]> _runs = [];
    private readonly long[] _bytes = new long[KeyGroups.Partitions]; // of each partition

    public PartitionedRuns(Schema schema, QueryMemory memory)
    {
        (_schema, _memory) = (schema, memory);
        _file = memory.NewFile();
    }

    /// <summary>The columns of the rows.</summary>
    public Schema Schema => _schema;

    /// <summary>The rows written.</summary>
    public long Rows { get; private set; }

    /// <summary>The bytes written of each partition, about.</summary>
    public ReadOnlySpan<long> Bytes => _bytes;

    /// <summary>Writes the rows of <paramref name="pieces"/>, which stay the caller's, as one run. One thread's at a time.</summary>
    public void Write(IReadOnlyList<IPartitionedPiece> pieces, int threads)
    {
        using var limited = NativeMemoryLedger.Limit(_memory.EndOfLots); // (what makes room is not to fail for want of it)
        long rows = pieces.Sum(static p => (long)p.Starts[^1]), bytes = pieces.Sum(static p => p.Bytes);
        if (rows == 0) return;
        long most = Math.Max(64, Math.Min(BatchBytes, Math.Max(1, _memory.Lot(1) / 4)) * rows / Math.Max(1, bytes)); // the rows of a batch
        var written = new List<Part>[Slices];
        WorkGroup.For(0, Slices, threads, slice =>
        {
            List<Part> parts = written[slice] = [];
            using BlockAppender appender = new(_schema);
            using BlockScratch scratch = new();
            int low = slice * (KeyGroups.Partitions / Slices), end = low + KeyGroups.Partitions / Slices;
            List<int> starts = [];
            for (int partition = low; partition < end; partition++)
            {
                starts.Add((int)appender.Rows);
                foreach (IPartitionedPiece piece in pieces)
                {
                    for (int start = piece.Starts[partition], last = piece.Starts[partition + 1]; start < last; start += Step)
                    {
                        scratch.Reset();
                        int length = Math.Min(Step, last - start);
                        Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(_schema.FieldsList.Count);
                        piece.Blocks(start, length, scratch, columns);
                        appender.Append(columns, length, scratch, share: false);
                        if (appender.Rows < 2 * most) continue;
                        // A partition goes on in the next batch where it is so large.
                        Cut(partition);
                        starts.Add(0);
                    }
                }
                if (appender.Rows >= most) Cut(partition);
            }
            if (appender.Rows > 0) Cut(end - 1);

            // The rows so far, of the partitions up to `partition`.
            void Cut(int partition)
            {
                using RecordBatch batch = appender.Take();
                parts.Add(new(_file.Write(batch), partition + 1 - starts.Count, [.. starts, batch.Length]));
                starts.Clear();
            }
        });
        Part[] run = [.. written.SelectMany(static parts => parts)];
        foreach (Part part in run)
        {
            for (int p = 0; p + 1 < part.Starts.Length; p++) _bytes[part.Low + p] += part.Batch.Bytes * (part.Starts[p + 1] - part.Starts[p]) / part.Batch.Rows;
        }
        Rows += rows;
        _runs.Add(run);
    }

    /// <summary>Writes the rows of <paramref name="pieces"/> by the partitions of the columns <paramref name="keysAt"/>, compared as <paramref name="types"/>; without any they are only read all together, as they came. The pieces are let go of as they are done with.</summary>
    public void Write(List<RecordBatch> pieces, int[] keysAt, IArrowType[] types, int threads)
    {
        using var limited = NativeMemoryLedger.Limit(_memory.EndOfLots); // (what makes room is not to fail for want of it)
        var parts = new PartitionedBatch?[pieces.Count];
        try
        {
            WorkGroup.For(0, parts.Length, threads, p =>
            {
                using RecordBatch piece = pieces[p];
                // Without keys any partition will do: such that they are written side by side, and read as they came.
                parts[p] = keysAt.Length > 0 ? new(piece, keysAt, types) : new(piece, (int)((long)p * KeyGroups.Partitions / parts.Length));
            });
            Write([.. parts.OfType<PartitionedBatch>()], threads);
        }
        finally
        {
            foreach (PartitionedBatch? part in parts) part?.Dispose();
        }
    }

    /// <summary>Where the rows of the partitions from <paramref name="low"/> to before <paramref name="high"/> lie: some rows of some batches, run after run.</summary>
    public IEnumerable<(SpilledBatch Batch, int Start, int Length)> Of(int low, int high)
    {
        foreach (Part[] run in _runs)
        {
            foreach (Part part in run)
            {
                int first = Math.Max(low, part.Low) - part.Low, last = Math.Min(high - part.Low, part.Starts.Length - 1);
                if (first < last && part.Starts[last] is var end && end > part.Starts[first]) yield return (part.Batch, part.Starts[first], end - part.Starts[first]);
            }
        }
    }

    /// <summary>A batch, in memory of its own; from any thread.</summary>
    public RecordBatch Read(SpilledBatch batch) => _file.Read(batch, _schema);

    /// <summary>Neighbouring partitions together, as many as have <paramref name="most"/> bytes at most, but one at least; to those of a partition written come <paramref name="beside"/> held in memory. None of <paramref name="without"/>.</summary>
    public List<(int Low, int High, long Bytes)> Ranges(long most, long beside, bool[]? without = null)
    {
        List<(int, int, long)> ranges = [];
        int low = 0;
        long held = 0;
        for (int p = 0; p < KeyGroups.Partitions; p++)
        {
            if (without?[p] == true)
            {
                if (p > low) ranges.Add((low, p, held));
                (low, held) = (p + 1, 0);
                continue;
            }
            long more = _bytes[p] + beside;
            if (p > low && held + more > most)
            {
                ranges.Add((low, p, held));
                (low, held) = (p, 0);
            }
            held += more;
        }
        if (low < KeyGroups.Partitions) ranges.Add((low, KeyGroups.Partitions, held));
        return ranges;
    }

    public void Dispose() => _file.Dispose();
}
