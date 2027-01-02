using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

// Windows over more rows than there is room for: written by the partitions of the keys that all of a round's windows are partitioned by, worked out some partitions at a time, and put back in the order
// they came by their numbers. Partitions that have no room themselves, and windows over all rows, are gone through in their order (WindowSink.Walk).
internal sealed partial class WindowSink
{
    /// <summary>
    /// How many times the memory of the rows the functions take beside them: the rows put in order, by some bytes a row and some more for each column they are sorted by, and the functions' values. What goes to
    /// make the rows one batch is given back as it is copied. (Measured over 5 to 29 million rows of 20 to 71 bytes, one to three functions: 0.56 to 1.41 times, and never more than this says.)
    /// </summary>
    private double More => field > 0 ? field : field = Math.Max(functions.Where((_, f) => IsRead(read, columns.Length + f)).All(IsPlain) ? 1 : MoreOfOthers,
        (OrderBytes + KeyBytes * (double)orders.Max(static o => o.OrderBy.Length) + functions.Where((_, f) => IsRead(read, columns.Length + f)).Sum(static f => KeptColumns.WidthOf(ValueTypes.AsViews(f.Of.Type)) + 1))
            / Math.Max(1, _inputs.Sum(static c => KeptColumns.WidthOf(c.Type))));

    private const int OrderBytes = 24, KeyBytes = 12;

    /// <summary>
    /// The same at least of functions that keep more than a value a row: values by frame or by partition, lists, what a method makes. And of every function where rows are read back:
    /// larger lots were no faster.
    /// </summary>
    private const double MoreOfOthers = 2.5;

    private static bool IsPlain(WindowFunction function) => function is { Frame: null, Ends: null, Scan: null, Of.ByGrouping: false };

    /// <summary>
    /// The functions worked out over the rows partitioned one way: by keys that the partitions of all their windows have. (Rows of one partition of any of those are then in one of theirs.) Without keys: those over all rows.
    /// </summary>
    private sealed record Round(KeptColumn[] By, List<int> Functions);

    private bool _whole, _inAnyOrder;

    /// <summary>The stages, their windows told whether their rows may come in any order: where one stage alone reads them, and groups them by what does not go by it.</summary>
    public static Stage[] OrderAsked(Stage[] stages, EngineOptions options)
    {
        if (options.Memory is null || !stages.Any(static s => s.Sink is WindowSink)) return stages;
        return [.. stages.Select((stage, number) => stage.Sink is WindowSink { _inAnyOrder: false } sink && stages.Where(s => s.Reads.Contains(number)).ToArray() is [var reader] && IsFree(reader, number)
            ? stage with { Sink = new WindowSink(sink.All, sink.Orders, sink.Functions, sink.Read) { _inAnyOrder = true } } : stage)];

        static bool IsFree(Stage reader, int number) => reader.Sink is IGroupingSink { Ways: var ways } && ways.All(static w => !w.ReadsOrder)
            && reader.Pipelines.All(p => p.Window is null && !p.Steps.Any(static s => s is LimitStep or LeadingStep) && !p.Columns.Any(static c => c.Ordinal == SourceColumn.RowNumber) && !p.Tables.Contains(number));
    }

    /// <summary>How many times larger than the rows worked on at a time those of one partition may be before it is gone through in its order: that takes a sort of its own.</summary>
    private const int LargerBy = 2;

    /// <summary>The rounds of those that are read, the one over all rows last.</summary>
    private Round[] Rounds()
    {
        List<Round> rounds = [];
        for (int f = 0; f < functions.Length; f++)
        {
            if (!IsRead(read, columns.Length + f)) continue;
            KeptColumn[] by = orders[functions[f].Order].PartitionBy;
            int known = rounds.FindIndex(r => by.Length == 0 ? r.By.Length == 0 : r.By.Any(k => by.Any(b => b.Register == k.Register)));
            if (known < 0) rounds.Add(new([.. by.DistinctBy(static k => k.Register)], [f]));
            else
            {
                rounds[known].Functions.Add(f);
                rounds[known] = rounds[known] with { By = [.. rounds[known].By.Where(k => by.Any(b => b.Register == k.Register))] };
            }
        }
        return [.. rounds.OrderBy(static r => r.By.Length == 0)];
    }

    public override IGathering Start(EngineOptions options) => !_whole && options.Memory is not null && _inputs.Length > 0 && Rounds() is { Length: > 0 } rounds ? new SpillingGathering(this, rounds, options) : Start();

    /// <summary>
    /// The rows as they come, until they have no room. Written they are two: the columns that go on lie in a file as they came, and those the functions read, with the rows' numbers, are partitioned and sorted. What
    /// the functions make of them comes back in the order of the numbers, and stands beside the others then (<see cref="BesideSpill"/>).
    /// </summary>
    private sealed class SpillingGathering : RowGathering
    {
        private readonly WindowSink _sink;
        private readonly Round[] _rounds;
        private readonly EngineOptions _options;
        private readonly KeptColumn[] _read; // what the functions read, and the rows' numbers
        private readonly int[] _on; // where the columns that go on lie among the inputs, each once
        private readonly Schema _readSchema, _onSchema;
        private readonly int _number;
        private readonly bool _together; // the rows are given as the last pass has them: every column that goes on is one the functions read
        private readonly Pass? _first; // the pass whose order the rows are sorted in as they are written; null: they are partitioned
        private PartitionedRuns? _parts;
        private SortedRuns? _sorted;
        private SpillFile? _file;
        private readonly List<SpilledBatch> _kept = []; // in it
        private long _written;

        public SpillingGathering(WindowSink sink, Round[] rounds, EngineOptions options) : base(sink._inputs, options.Memory!.PieceRows, memory: options.Memory, more: sink.More)
        {
            (_sink, _rounds, _options) = (sink, rounds, options);
            _number = sink.Inputs.Max() + 1;
            _read = [.. rounds.SelectMany(static r => r.Functions).SelectMany(f => InputsOf(sink.Functions[f], sink.Orders[sink.Functions[f].Order])).DistinctBy(static c => c.Register), new(_number, Int64Type.Default)];
            _on = [.. KeptColumns.Places(sink.All, sink.Inputs, sink.Read).Where(static at => at >= 0).Distinct()];
            _together = sink._inAnyOrder && _on.All(at => _read.Any(c => c.Register == sink._inputs[at].Register));
            if (_together) _on = [];
            (_readSchema, _onSchema) = (KeptColumns.SchemaOf(_read), KeptColumns.SchemaOf([.. _on.Select(at => sink._inputs[at])]));
            if (rounds[0].By.Length == 0 && sink.Passes(rounds[0].Functions)[0] is var pass && !sink.IsAsTheyCome(pass)) _first = pass;
        }

        protected override void Write()
        {
            List<RecordBatch> pieces = Rows.TakePieces(), read = [], on = [];
            try
            {
                int[] at = [.. _read[..^1].Select(c => _sink.Inputs.IndexOf(c.Register))];
                foreach (RecordBatch piece in pieces)
                {
                    // (The columns stay the piece's: what goes on is a share of them.)
                    read.Add(new(_readSchema, [.. at.Select(c => ArrowBatches.SliceShared(piece.Column(c), 0, piece.Length)), RowNumbers.Range(_written, piece.Length)], piece.Length));
                    _written += piece.Length;
                    if (_on.Length > 0) on.Add(ArrowBatches.SliceShared(_onSchema, [.. _on.Select(piece.Column)], 0, piece.Length));
                }
            }
            catch
            {
                read.Concat(on).ToList().ForEach(static b => b.Dispose());
                throw;
            }
            finally
            {
                foreach (RecordBatch piece in pieces) piece.Dispose();
            }
            try
            {
                if (_on.Length > 0)
                {
                    List<RecordBatch> mine = on;
                    on = [];
                    KeptSpill.Write(_file ??= Memory!.NewFile(), mine, _kept, _options.Workers);
                }
                if (_first is not null)
                {
                    List<RecordBatch> mine = read;
                    read = [];
                    (_sorted ??= _sink.Sorting(_first, _read, _number).Runs(Memory!)).Add(mine, _options.Workers);
                }
                else (_parts ??= new(_readSchema, Memory!)).Write(read, KeptColumns.Places(_rounds[0].By, KeptColumns.Registers(_read)), [.. _rounds[0].By.Select(static k => k.Type)], _options.Workers);
                if (Memory!.Watch is { } watch) Interlocked.Increment(ref watch.Joined);
            }
            finally
            {
                foreach (RecordBatch piece in read.Concat(on)) piece.Dispose();
            }
        }

        public override IRowBlocks? Finish(int threads, StopFlag stop)
        {
            if (_written == 0) return _sink.Finished(this, Rows, threads, stop);
            if (Rows.Count > 0) Write();
            SharedRows? first = null;
            PartitionedRuns? runs = null;
            IRowBlocks? values = null;
            try
            {
                if (_sorted is not null)
                {
                    SpilledRows sorted = _sorted.Finish(threads);
                    _sorted = null;
                    first = new(sorted, sorted.Rows);
                }
                (runs, _parts) = (_parts, null);
                // The functions' columns, by the numbers of the rows; or, in any order, all that is asked for.
                KeptColumn[] made = [.. _rounds.SelectMany(static r => r.Functions).Select(f => new KeptColumn(Register(f), TypeOf(f)))], given = [new(_number, Int64Type.Default), .. made];
                KeepSink all = new([.. _sink.All, .. _sink.Functions.Select((_, f) => new KeptColumn(Register(f), TypeOf(f)))], read: _sink.Read);
                if (_together) given = all.Kept;
                using IGathering ordered = (_together ? (StageSink)all : SortSink.Of(made, given, given[0], null)).Start(_options);
                KeptColumn[] rows = _read;
                long lot = Memory!.Lot(1 + MoreOfOthers);
                for (int r = 0; r < _rounds.Length; r++)
                {
                    bool last = r == _rounds.Length - 1;
                    KeptColumn[] next = _sink.With(rows, _rounds[r].Functions, Register);
                    KeptColumn[] by = last ? [] : _rounds[r + 1].By;
                    using IGathering? partitioned = last ? null : new ProbeSink(next, KeptColumns.Places(by, KeptColumns.Registers(next)), [.. by.Select(static k => k.Type)], numbered: false).Start(_options);
                    IOrderedSink to = (IOrderedSink)(partitioned ?? ordered);
                    if (_rounds[r].By.Length == 0)
                    {
                        if (!Walk(first is null ? new PartitionedEntry(runs!, [.. runs!.Of(0, KeyGroups.Partitions)]) : new HeldEntry(first), first is not null)) return null;
                    }
                    else
                    {
                        WindowSink some = new(rows, _sink.Orders, [.. _rounds[r].Functions.Select(f => _sink.Functions[f])]) { _whole = true };
                        Schema schema = KeptColumns.SchemaOf(next);
                        int[]? at = last ? KeptColumns.Places(given, KeptColumns.Registers(next)) : null;
                        foreach (var (low, high, bytes) in runs!.Ranges(lot, beside: 0))
                        {
                            if (stop.IsSet) return null;
                            if (!runs.Of(low, high).Any()) continue;
                            if (bytes > LargerBy * lot)
                            {
                                if (!Walk(new PartitionedEntry(runs, [.. runs.Of(low, high)]), sorted: false)) return null;
                                continue;
                            }
                            using ResultStream stream = new(Of(runs, low, high, rows, some, _number, inOrder: r == 0), schema, _options);
                            while (stream.ReadNextRecordBatch() is { } batch)
                            {
                                if (at is null) to.Append(batch);
                                else using (batch) to.Append(ArrowBatches.SliceShared(to.Schema, [.. at.Select(batch.Column)], 0, batch.Length));
                            }
                        }
                    }
                    rows = next;
                    if (last) break;
                    runs?.Dispose();
                    runs = ((SpilledSide)partitioned!.Finish(threads, stop)!).Runs;

                    bool Walk(StageEntry entry, bool sorted)
                    {
                        if (Memory!.Watch is { } watch) Interlocked.Increment(ref watch.Walked);
                        return _sink.Walk(entry, rows, _rounds[r].Functions, Register, _number, inOrder: r == 0, sorted, last ? given : next, to, _options, stop);
                    }
                }
                values = ordered.Finish(threads, stop);
                if (values is null) return null;
                if (_together)
                {
                    IRowBlocks rowsAlone = values;
                    values = null;
                    return rowsAlone;
                }
                // Where each column lies: among those that go on, or behind them, among the functions'.
                int[] ons = KeptColumns.Places(_sink.All, _sink.Inputs, _sink.Read);
                int[] places = [.. ons.Select(at => at < 0 ? -1 : _on.IndexOf(at)), .. _sink.Functions.Select((_, f) => System.Array.FindIndex(made, m => m.Register == Register(f)) is >= 0 and var at ? _on.Length + at : -1)];
                BesideSpill beside = new(_on.Length == 0 ? null : new KeptSpill(_file!, _onSchema, _kept, [.. Enumerable.Range(0, _on.Length)], turned: false), _on.Length, new(values, values.Rows), places, _written);
                (_file, values) = (null, null);
                return beside;
            }
            finally
            {
                values?.Dispose();
                first?.Release();
                runs?.Dispose();
                Dispose();
            }

            int Register(int function) => _number + 1 + function;

            IArrowType TypeOf(int function) => ValueTypes.AsViews(_sink.Functions[function].Of.Type);
        }

        public override void Dispose()
        {
            _parts?.Dispose();
            _sorted?.Dispose();
            _file?.Dispose();
            base.Dispose();
        }

        // The stages that work out a round's functions for the rows of some partitions. Tied rows are to come as they came first: a later round has them in some other order.
        private static Stage[] Of(PartitionedRuns runs, int low, int high, KeptColumn[] rows, WindowSink sink, int number, bool inOrder)
        {
            SourceColumn[] columns = SpilledJoin.ColumnsOf(rows);
            int[] all = [.. columns.Select(static c => c.Register)];
            Pipeline reading = SpilledJoin.Reading(new PartitionedEntry(runs, [.. runs.Of(low, high)]), columns, all);
            Stage Reads(int stage, StageSink? of, int width)
            {
                SourceColumn[] some = [.. Enumerable.Range(0, width).Select(c => new SourceColumn(c, $"{c}", c < rows.Length ? rows[c].Type : ValueTypes.AsViews(sink.Functions[c - rows.Length].Of.Type), c < rows.Length ? rows[c].Register : -1))];
                int free = all.Max() + 1;
                some = [.. some.Select(c => c.Register >= 0 ? c : c with { Register = free++ })];
                return new([SpilledJoin.Reading(null, some, of?.Inputs ?? [.. some.Select(static c => c.Register)]) with { Reads = stage }], of);
            }
            int width = rows.Length + sink.Functions.Length;
            if (inOrder) return [new([reading with { Output = sink.Inputs }], sink), Reads(0, null, width)];
            SortSink sort = new(rows, [(rows.First(k => k.Register == number), default)]);
            return [new([reading with { Output = sort.Inputs }], sort), Reads(0, sink, rows.Length), Reads(1, null, width)];
        }
    }

    private KeptColumn[] All => columns;
}

/// <summary>Rows of which some columns lie in a file as they came, and others, worked out for them, come in the same order from elsewhere: as many of each.</summary>
/// <param name="kept">The first ones, its own; null: there are none.</param>
/// <param name="keptColumns">How many those are.</param>
/// <param name="values">The others, its own.</param>
/// <param name="at">Where each column of the result lies among the first ones and, behind them, the others; -1: it is not read.</param>
/// <param name="count">The rows.</param>
internal sealed class BesideSpill(KeptSpill? kept, int keptColumns, SharedRows values, int[] at, long count) : SpilledRows
{
    public override long Count => count;

    public override IStageEntry Start(EngineOptions options) => new Reading(this, options);

    public override void Dispose()
    {
        kept?.Dispose();
        values.Release();
    }

    private sealed class Reading(BesideSpill rows, EngineOptions options) : IStageEntry
    {
        private readonly IStageEntry? _first = rows.Kept?.Start(options), _second = new HeldEntry(rows.Values).Start(options);
        private SharedRows? _left, _right;
        private int _leftAt, _rightAt;

        public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
        {
            if (_right is null && (_right = await _second!.NextAsync(async, cancellationToken).ConfigureAwait(false)) is null) return null;
            if (_first is not null) _left ??= await _first.NextAsync(async, cancellationToken).ConfigureAwait(false);
            int length = Math.Min(_right.Count - _rightAt, _left is null ? int.MaxValue : _left.Count - _leftAt);
            SharedRows both = new(new Beside(rows.At, rows.KeptColumns, _left, _leftAt, _right, _rightAt, length), length);
            (_leftAt, _rightAt) = (_leftAt + length, _rightAt + length);
            if (_leftAt == _left?.Count) Let(ref _left, ref _leftAt);
            if (_rightAt == _right.Count) Let(ref _right, ref _rightAt);
            return both;
        }

        private static void Let(ref SharedRows? rows, ref int at)
        {
            rows?.Release();
            (rows, at) = (null, 0);
        }

        public void Dispose()
        {
            Let(ref _left, ref _leftAt);
            Let(ref _right, ref _rightAt);
            _first?.Dispose();
            _second?.Dispose();
        }
    }

    /// <summary>Some rows of either, which it holds.</summary>
    private sealed class Beside : IRowBlocks
    {
        private readonly int[] _at;
        private readonly int _leftColumns, _leftStart, _rightStart;
        private readonly SharedRows? _left;
        private readonly SharedRows _right;

        public Beside(int[] at, int leftColumns, SharedRows? left, int leftStart, SharedRows right, int rightStart, int rows)
        {
            (_at, _leftColumns, _left, _leftStart, _right, _rightStart, Rows) = (at, leftColumns, left, leftStart, right, rightStart, rows);
            left?.Hold();
            right.Hold();
        }

        public int Rows { get; }

        public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) =>
            _at[column] < _leftColumns ? _left!.Blocks.Block(_at[column], _leftStart + start, length, scratch) : _right.Blocks.Block(_at[column] - _leftColumns, _rightStart + start, length, scratch);

        public long Items(int column, int start, int length) =>
            _at[column] < _leftColumns ? _left!.Blocks.Items(_at[column], _leftStart + start, length) : _right.Blocks.Items(_at[column] - _leftColumns, _rightStart + start, length);

        public int EndOfPiece(int start) =>
            Math.Min(Rows, Math.Min(_left is null ? int.MaxValue : _left.Blocks.EndOfPiece(_leftStart + start) - _leftStart, _right.Blocks.EndOfPiece(_rightStart + start) - _rightStart));

        public void Dispose()
        {
            _left?.Release();
            _right.Release();
        }
    }

    private KeptSpill? Kept => kept;

    private int KeptColumns => keptColumns;

    private SharedRows Values => values;

    private int[] At => at;
}
