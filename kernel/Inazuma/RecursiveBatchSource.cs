using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Grouping;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma;

/// <summary>
/// The rows of a <see cref="RecursiveTable"/>, found as they are read: those of its seed, then round after round those its step makes of the rows of the round before, until one gives none. What the
/// step reads beside the round is worked out by the first and kept (<see cref="LastingStages"/>). No round begins before its reader wants more rows than there are, so a limit behind it ends a
/// recursion that has no end of its own. One that holds more memory than the process may is ended with an error of ours, before the system ends the process (<see cref="HeldValues.MostBytes"/>).
/// </summary>
internal sealed class RecursiveBatchSource : IBatchSource
{
    private readonly RecursiveTable _table;
    private readonly EngineOptions _options;
    private readonly CompiledQuery _seed;

    /// <exception cref="UnsupportedPlanException">Parts of its plans the engine does not run.</exception>
    public RecursiveBatchSource(RecursiveTable table, EngineOptions options)
    {
        (_table, _options) = (table, options);
        _seed = CompiledQuery.Create(table.Seed.Plan, table.Seed.Sources, options, table.Seed.InOrder);
        CompiledQuery step = Compile(new(table)); // what the engine does not run of the step is told before a row is read
        if (options.Explains) Plans = [("the first rows", _seed.Explain()), ("then, until no rows come, of the rows before", step.Explain())];
    }

    public IEnumerable<(string Heading, string Plan)> Plans { get; } = [];

    public string Kind => "recursive";

    public string Name => _table.Name;

    public LogicalSchema Schema => _table.Schema;

    // (The rows of a round are a run's own, and so is the step over them. Its joins are hashed: a side merged would be read again each round.)
    private CompiledQuery Compile(Round round) => CompiledQuery.Create(_table.Step.Plan,
        [.. _table.Step.Sources.Select(s => s is SourceBinding.Table { source: RecursionRound } ? SourceBinding.NewTable(round) : s)], _options with { Merge = false, Group = false }, _table.Step.InOrder, round);

    public IBatchStream Open(IReadOnlyList<int> columns)
    {
        Round round = new(_table);
        CompiledQuery step = Compile(round);
        return new Rounds(this, step, round, columns);
    }

    /// <summary>The rows the step reads: those of the last round.</summary>
    private sealed class Round(RecursiveTable table) : IBatchSource, ISourceStatistics
    {
        public List<RecordBatch> Batches { get; set; } = [];

        public string Name => table.Name;

        public string Kind => "the rows before";

        public LogicalSchema Schema => table.Schema;

        public FSharpOption<long>? EstimatedRows => ((ISourceStatistics)table.Round).EstimatedRows;

        public IBatchStream Open(IReadOnlyList<int> columns) => new Slices(Batches, columns);

        public void Clear()
        {
            foreach (RecordBatch batch in Batches) batch.Dispose();
            Batches.Clear();
        }
    }

    private static RecordBatch Slice(RecordBatch batch, IReadOnlyList<int> columns) =>
        ArrowBatches.SliceShared(new Schema([.. columns.Select(c => batch.Schema.FieldsList[c])], null), [.. columns.Select(batch.Column)], 0, batch.Length);

    private sealed class Slices(List<RecordBatch> batches, IReadOnlyList<int> columns) : IBatchStream
    {
        private int _next;

        public Schema Schema => new([.. columns.Select(c => batches[0].Schema.FieldsList[c])], null);

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => _next < batches.Count ? Slice(batches[_next++], columns) : null;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public void Dispose()
        {
        }
    }

    /// <summary>One read of the table.</summary>
    private sealed class Rounds : IBatchStream
    {
        /// <summary>The rows of a round up to which one thread works on them, where the step reads no table again: waking others costs more.</summary>
        private const int FewRows = 8192;

        private readonly RecursiveBatchSource _source;
        private readonly CompiledQuery _step;
        private readonly Round _round;
        private readonly IReadOnlyList<int> _columns;
        private readonly LastingStages _lasting;
        private readonly SeenRows? _seen; // null: equal rows are rows of their own
        private readonly BlockAppender _small; // rows to give, put together of rounds of few
        private readonly Queue<RecordBatch> _ready = [];
        private readonly EngineOptions _options, _alone;
        private readonly long _most = Math.Min(HeldValues.MostBytes, Math.Max(256L << 20, GC.GetGCMemoryInfo().TotalAvailableMemoryBytes / 2)); // (one without an end is not to fill the machine first)
        private readonly long _heap = GC.GetGCMemoryInfo().HeapSizeBytes; // what was there before is no one's here
        private List<RecordBatch> _found = []; // by the round at work
        private IBatchStream? _run; // the round at work, the seed the first
        private long _rounds, _rows, _given, _looked;
        private bool _finished;

        public Rounds(RecursiveBatchSource source, CompiledQuery step, Round round, IReadOnlyList<int> columns)
        {
            (_source, _step, _round, _columns) = (source, step, round, columns);
            _options = source._options with { MostHeld = _most };
            _alone = _options with { Threads = 1 };
            _lasting = step.Lasting(round);
            Schema = new([.. columns.Select(c => source._seed.Schema.FieldsList[c])], null);
            _small = new(Schema, _ready.Enqueue);
            if (source._table.Distinct) _seen = new([.. source._seed.Schema.FieldsList.Select(static f => f.DataType)]);
        }

        public Schema Schema { get; }

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => DualMode.Sync(ReadAsync(async: false, cancellationToken));

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => ReadAsync(async: true, cancellationToken);

        private async ValueTask<RecordBatch?> ReadAsync(bool async, CancellationToken cancellationToken)
        {
            if (!RuntimeHelpers.TryEnsureSufficientExecutionStack()) throw Depth.tooDeep(); // (one that starts from another reads it from here)
            try
            {
                while (true)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (_ready.TryDequeue(out RecordBatch? made))
                    {
                        _given += made.Length;
                        return made;
                    }
                    if (_finished) return null;
                    _run ??= Start();
                    if (await _run.ReadAsync(async, cancellationToken).ConfigureAwait(false) is not { } batch) End();
                    else if (batch.Length > 0) Take(batch);
                    else batch.Dispose();
                }
            }
            catch (MemoryLimitException limit)
            {
                throw TooMuch(limit.Held);
            }
        }

        private IBatchStream Start()
        {
            if (_rounds == 0) return _source._seed.Execute(_options);
            bool alone = _lasting is { IsComplete: true, ReadsTables: false } && _round.Batches.Sum(static b => (long)b.Length) <= FewRows;
            return _step.Execute(alone ? _alone : _options, _lasting);
        }

        // The round at work gave all its rows: they are the next one's to read.
        private void End()
        {
            _run!.Dispose();
            _run = null;
            if (_rounds++ > 0) _lasting.Complete();
            _round.Clear();
            (_round.Batches, _found) = (_found, _round.Batches);
            if (_round.Batches.Count > 0) return;
            _finished = true;
            Give();
        }

        // Rows of the round at work, this one's from now on.
        private void Take(RecordBatch batch)
        {
            long before = NativeMemoryLedger.ThreadLimit;
            NativeMemoryLedger.ThreadLimit = _most;
            try
            {
                RecordBatch? rows = _seen is null ? batch : _seen.New(batch);
                if (rows is null) return;
                _found.Add(rows);
                _rows += rows.Length;
                Hand(rows);
            }
            finally
            {
                NativeMemoryLedger.ThreadLimit = before;
            }
            Look();
        }

        // Rows on their way out: many as they are, few with those of the rounds after them, but never held back for more rows than were given yet: whoever wants a few of them is not to wait for many.
        private void Hand(RecordBatch batch)
        {
            RecordBatch rows = Slice(batch, _columns);
            if (rows.Length >= _source._options.PassRows)
            {
                Give();
                _ready.Enqueue(rows);
                return;
            }
            using (rows) _small.Append(rows);
            if (_small.Rows >= Math.Min(_given, _source._options.BatchRows)) Give();
        }

        private void Give()
        {
            if (_small.Rows > 0) _ready.Enqueue(_small.Take());
        }

        // What whoever reads the rows makes of them counts too: a list of them grows on the managed heap, and is there one and a half times or more as it is copied into a longer one. (Looked at once a millisecond at most.)
        private void Look()
        {
            if (Environment.TickCount64 is var now && now == _looked) return;
            _looked = now;
            long held = NativeMemoryLedger.Bytes + Math.Max(0, GC.GetGCMemoryInfo().HeapSizeBytes - _heap) / 2 * 3;
            if (held > _most) throw TooMuch(held);
        }

        private NotSupportedException TooMuch(long held) => new(
            $"The recursive query {_source.Name} has found {_rows} rows in {_rounds} rounds, and the data in memory take {held >> 20} MiB, more than the {_most >> 20} MiB they may. If it has no end, give it one: "
            + "a condition in the part that reads itself (WHERE depth < 100), UNION in place of UNION ALL where it comes back to rows it had, or a LIMIT where its rows are read.");

        public void Dispose()
        {
            _run?.Dispose();
            _run = null;
            _finished = true;
            _round.Clear();
            foreach (RecordBatch batch in _found) batch.Dispose();
            _found.Clear();
            while (_ready.TryDequeue(out RecordBatch? batch)) batch.Dispose();
            _small.Dispose();
            _seen?.Dispose();
            _lasting.Dispose();
        }
    }

    /// <summary>The rows a recursion gave so far, to tell those it has not given: equal as DISTINCT has it.</summary>
    private sealed unsafe class SeenRows(IArrowType[] types) : IDisposable
    {
        private const int Step = 2048;

        private readonly KeyGroups _groups = new(types.Length);
        private readonly BlockScratch _scratch = new();

        /// <summary>The rows of a batch, given over to it, that are equal to none before them; null: there is none.</summary>
        public RecordBatch? New(RecordBatch batch)
        {
            RowGatherer? rows = null;
            try
            {
                using ArrowBlocks blocks = new();
                blocks.Open(batch, views: true);
                int kept = 0;
                for (int start = 0; start < batch.Length; start += Step)
                {
                    _scratch.Reset();
                    int length = Math.Min(Step, batch.Length - start), known = _groups.Count;
                    Span<ColumnBlock> columns = _scratch.Rent<ColumnBlock>(types.Length);
                    for (int c = 0; c < columns.Length; c++) columns[c] = blocks.Block(c, start, length, _scratch);
                    int* groups = _scratch.RentPointer<int>(length);
                    _groups.Assign(columns, types, new(groups, length), _scratch);
                    int added = _groups.Count - known;
                    // While every row is new, none is copied: the batch goes on as it is.
                    if (rows is null && added == length)
                    {
                        kept += added;
                        continue;
                    }
                    if (rows is null)
                    {
                        rows = Gatherer();
                        if (start > 0) rows.Append(ArrowBatches.SliceShared(batch.Schema, [.. batch.Arrays], 0, start)); // given over
                    }
                    if (added == 0) continue;
                    // Groups are numbered as they appear: a row opens one when its number is the next.
                    Span<ulong> opens = _scratch.RentMask(length);
                    opens.Clear();
                    for (int i = 0, next = known; next < _groups.Count; i++)
                    {
                        if (groups[i] != next) continue;
                        opens[i >> 6] |= 1UL << (i & 63);
                        next++;
                    }
                    rows.Append(columns, length, opens, added, _scratch, share: false);
                    kept += added;
                }
                if (rows is null) return batch;
                RecordBatch? found = kept == 0 ? null : rows.Take(threads: 1);
                batch.Dispose();
                return found;
            }
            catch
            {
                batch.Dispose();
                throw;
            }
            finally
            {
                rows?.Dispose();
            }

            RowGatherer Gatherer() => new([.. types.Select(static (type, c) => new KeptColumn(c, type))]);
        }

        public void Dispose()
        {
            _groups.Dispose();
            _scratch.Dispose();
        }
    }
}
