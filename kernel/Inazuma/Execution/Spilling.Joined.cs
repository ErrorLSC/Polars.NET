using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

// Joins whose build side has no room: both sides are written by the partitions of their keys, and joined some partitions at a time.

/// <summary>The rows of a side of a join in a file by the partitions of their keys, in the columns of <see cref="PartitionedRuns.Schema"/>.</summary>
/// <param name="runs">The rows, its own.</param>
/// <param name="sink">Of a build side: what makes its table; null: these are the rows that probe.</param>
internal sealed class SpilledSide(PartitionedRuns runs, JoinSink? sink) : IRowBlocks
{
    public PartitionedRuns Runs => runs;

    public JoinSink? Sink => sink;

    public int Rows => (int)Math.Min(int.MaxValue, runs.Rows);

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) => throw new InvalidOperationException("The rows of a join in a file are read by partitions.");

    public void Dispose() => runs.Dispose();
}

/// <summary>Rows kept as they come, until they have no room: then, or once they are all there, they are written by the partitions of their keys.</summary>
/// <param name="inputs">The columns.</param>
/// <param name="keysAt">Which of them are the keys; none: the rows are only read all together.</param>
/// <param name="types">The types the keys are compared as.</param>
/// <param name="numberedFrom">Each row is written with its number among all, in a column behind the others: that of the first one; null: without.</param>
/// <param name="memory">Says when there is no room.</param>
/// <param name="more">How many times the memory of the rows what is made of them takes beside them.</param>
/// <param name="threads">The threads that work.</param>
internal abstract class PartitioningGathering(KeptColumn[] inputs, int[] keysAt, IArrowType[] types, long? numberedFrom, QueryMemory? memory, double more, int threads)
    : RowGathering(inputs, memory?.PieceRows ?? long.MaxValue, memory: memory, more: more)
{
    private readonly Schema _schema = KeptColumns.SchemaOf(numberedFrom is not null ? [.. inputs, new(-1, Int64Type.Default)] : inputs);
    private long _written = numberedFrom ?? 0;

    /// <summary>The rows in the file; null: none are.</summary>
    protected PartitionedRuns? Runs { get; set; }

    /// <summary>What takes some of the rows before they are written; null: nothing does.</summary>
    protected ResidentPartitions? Resident { get; init; }

    protected override bool Asks(RowGatherer rows) => Resident?.Asks(rows) == true;

    protected override void Write()
    {
        List<RecordBatch> pieces = Rows.TakePieces();
        try
        {
            Runs ??= new(_schema, Memory!);
            for (int p = 0; numberedFrom is not null && p < pieces.Count; p++)
            {
                pieces[p] = new(_schema, [.. pieces[p].Arrays, RowNumbers.Range(_written, pieces[p].Length)], pieces[p].Length);
                _written += pieces[p].Length;
            }
            if (Resident is null) Runs.Write(pieces, keysAt, types, threads);
            else Resident.Write(Runs, pieces, keysAt, types, threads);
            if (Memory!.Watch is { } watch) Interlocked.Increment(ref watch.Joined);
        }
        finally
        {
            foreach (RecordBatch piece in pieces) piece.Dispose();
        }
    }

    /// <summary>Writes the rows still held; all there are, given over to <paramref name="sink"/>'s side.</summary>
    protected SpilledSide Written(JoinSink? sink)
    {
        if (Rows.Count > 0) Write();
        SpilledSide side = new(Runs ??= new(_schema, Memory!), sink);
        Runs = null;
        return side;
    }

    public override void Dispose()
    {
        Runs?.Dispose();
        base.Dispose();
    }
}

/// <summary>The rows that probe a join whose build side is in a file: they are written by the partitions of their keys as well.</summary>
internal sealed class ProbeSink(KeptColumn[] inputs, int[] keysAt, IArrowType[] types, bool numbered) : StageSink
{
    public override int[] Inputs { get; } = KeptColumns.Registers(inputs);

    public override StageSink Pruned(IReadOnlySet<int> read) => this;

    public override bool Merges => false;

    public override IGathering Start() => throw new NotSupportedException();

    private ResidentPartitions? _resident;

    /// <summary>The same, of whose rows <paramref name="resident"/> takes those it can.</summary>
    public ProbeSink With(ResidentPartitions resident) => new(inputs, keysAt, types, numbered) { _resident = resident };

    public override IGathering Start(EngineOptions options) => new Gathering(inputs, keysAt, types, numbered, options, _resident);

    private sealed class Gathering : PartitioningGathering
    {
        public Gathering(KeptColumn[] inputs, int[] keysAt, IArrowType[] types, bool numbered, EngineOptions options, ResidentPartitions? resident)
            : base(inputs, keysAt, types, numbered ? 0 : null, options.Memory, more: 1, options.Workers) => Resident = resident;

        public override IRowBlocks Finish(int threads, StopFlag stop)
        {
            SpilledSide side = Written(null);
            Dispose();
            return side;
        }
    }
}

/// <summary>
/// The rows of a join whose build side is in a file (<see cref="SpilledSide"/>): the stage that looks for rows in it is cut there as it is run. What comes before is a stage of its own, whose rows are
/// written by the partitions of their keys too; then the partitions are joined, some at a time, by a table of theirs; and what the join gives enters the rest of the stage. It comes in the order of the rows
/// that probe, or of the build side's where the join gives those, where that is asked for (<see cref="JoinProbe.InOrder"/>): sorted by the rows' numbers.
/// </summary>
/// <param name="Before">The pipelines before the join, their sink a <see cref="ProbeSink"/>.</param>
/// <param name="Gathered">What the stages before gathered, by number.</param>
/// <param name="Built">The build side: it stays whose it is.</param>
/// <param name="Kept">The columns written of the rows that probe, their registers those of <paramref name="Joining"/>.</param>
/// <param name="Joining">What joins them: a pipeline that ends in the probe, or has the one step that keeps rows by it; the table is stage 0.</param>
/// <param name="After">What reads rows of the build side once all probes are done (<see cref="Pipeline.Part"/>), if anything does.</param>
/// <param name="Taken">Which of the columns those give go on, and their types.</param>
/// <param name="InOrder">Whether they do in order: a row's number is then the first of the columns.</param>
internal sealed record SpilledJoin(Stage Before, SharedRows?[] Gathered, SpilledSide Built, KeptColumn[] Kept, Pipeline Joining, Pipeline? After, (int Ordinal, IArrowType Type)[] Taken, bool InOrder) : RowsEntry
{
    /// <summary>How many times the memory of the build side's rows a table of them takes, with the rows as they are read.</summary>
    public const double More = 3;

    /// <summary>
    /// The stages with their build sides told whether they may be written to a file: those with keys that joins alone read, not others that take their rows as rows (<see cref="BuildRows.All"/>).
    /// </summary>
    public static Stage[] Spilling(Stage[] stages, EngineOptions options)
    {
        if (options.Memory is null || !stages.Any(static s => s.Sink is JoinSink)) return stages;
        return [.. stages.Select((stage, number) => stage.Sink is JoinSink { KeyTypes.Length: > 0 } sink && stages.All(s => MayBeWritten(s, number)) ? stage with { Sink = sink.Spilling(IsNumbered(number)) } : stage)];

        // The rows of the build side that come after the probes go where what those give goes.
        static bool MayBeWritten(Stage stage, int number)
        {
            Pipeline[] parts = [.. stage.Pipelines.Where(p => p.Reads == number)];
            return parts.Length == 0 || parts is [{ Part: not BuildRows.All, Next: >= 0 and var next }] && stage.Pipelines.Where(p => p.Probe?.Table == number).ToArray() is [var only] && only.Next == next
                && !stage.Pipelines.SelectMany(static p => p.Steps).OfType<JoinStep>().Any(s => s.Table == number);
        }

        bool IsNumbered(int number) => stages.SelectMany(static s => s.Pipelines).Any(p => p.Reads == number) && stages.SelectMany(static s => s.Pipelines).Any(p => p.Probe is { InOrder: true } probe && probe.Table == number);
    }

    /// <summary>The stage as it is run: cut at the last join of each way whose build side is in a file. (One before that is met as what comes before the cut is run.)</summary>
    public static Stage Cut(Stage stage, SharedRows?[] gathered)
    {
        for (int at = stage.Pipelines.Length - 1; at >= 0; at--)
        {
            Pipeline pipeline = stage.Pipelines[at];
            if (pipeline.Probe is { } probe && gathered[probe.Table]!.Blocks is SpilledSide ofProbe) stage = Cut(stage, at, probe, gathered, ofProbe);
            else if (System.Array.FindLastIndex(pipeline.Steps, s => s is JoinStep join && gathered[join.Table]!.Blocks is SpilledSide) is >= 0 and var step)
                stage = Cut(stage, at, step, gathered, (SpilledSide)gathered[((JoinStep)pipeline.Steps[step]).Table]!.Blocks);
        }
        return stage;
    }

    // At a probe, the end of a pipeline: what it gives enters in place of that pipeline.
    private static Stage Cut(Stage stage, int at, JoinProbe probe, SharedRows?[] gathered, SpilledSide built)
    {
        Pipeline last = stage.Pipelines[at];
        SourceColumn[] taken = [.. stage.Pipelines[last.Next].Columns.DistinctBy(static c => c.Ordinal).OrderBy(static c => c.Ordinal)];
        // (A column no one reads any more has no type here: a key stands in its place.)
        Dictionary<int, IArrowType> types = taken.Where(c => c.Ordinal < last.Output.Length).DistinctBy(c => last.Output[c.Ordinal]).ToDictionary(c => last.Output[c.Ordinal], static c => c.Type);
        int[] output = [.. last.Output.Select(r => types.ContainsKey(r) ? r : probe.Keys[0])];
        KeptColumn[] kept = KeptOf(types, probe.Keys, probe.On, built.Sink!);
        int number = NumberOf(kept);
        int after = System.Array.FindIndex(stage.Pipelines, p => p.Reads == probe.Table && p.Part != BuildRows.All);
        int[] numbered = probe.InOrder ? [number] : [];
        Pipeline joining = Reading(null, [], [.. numbered, .. output]) with
        {
            Joins = 1,
            Referred = new bool[output.Length + numbered.Length],
            Probe = probe with { Table = 0, Number = 0, Referred = new bool[probe.Built.Length] },
        };
        Pipeline? rest = after < 0 ? null : stage.Pipelines[after] with { Reads = 0 };
        if (rest is not null && probe.InOrder)
        {
            int own = rest.Registers;
            rest = rest with { Columns = [.. rest.Columns, new(built.Sink!.Columns, "number", Int64Type.Default, own)], Registers = own + 1, Output = [own, .. rest.Output] };
        }
        SpilledJoin entry = new(Ending(stage, at, last with { Probe = null }, kept, probe.Keys, built, probe.InOrder), gathered, built, kept, joining, rest,
            [.. taken.Select(c => (c.Ordinal + numbered.Length, ValueTypes.AsViews(c.Type)))], probe.InOrder);
        // The joined rows enter where those did that probed: the rows of other ways come before them and behind them as ever.
        int[] places = new int[taken.Length == 0 ? 0 : taken[^1].Ordinal + 1];
        for (int c = 0; c < taken.Length; c++) places[taken[c].Ordinal] = c;
        Pipeline joined = Reading(entry, entry.Columns(), places) with { Next = last.Next };
        return Placed(stage, at, joined, after);
    }

    // At a step that keeps rows: the steps behind it go on with those.
    private static Stage Cut(Stage stage, int at, int step, SharedRows?[] gathered, SpilledSide built)
    {
        Pipeline whole = stage.Pipelines[at];
        JoinStep join = (JoinStep)whole.Steps[step];
        Step[] rest = whole.Steps[(step + 1)..];
        HashSet<int> live = [.. whole.Output, .. whole.Probe?.Reads ?? [], .. whole.Many?.Reads ?? []];
        foreach (Step later in rest.Reverse())
        {
            if (later.Writes >= 0) live.Remove(later.Writes);
            live.UnionWith(later.Reads);
        }
        int[] registers = [.. live.Order()];
        Dictionary<int, IArrowType> types = registers.ToDictionary(static r => r, r => whole.Columns.FirstOrDefault(c => c.Register == r)?.Type ?? whole.Types[r]);
        KeptColumn[] kept = KeptOf(types, join.Keys, join.On, built.Sink!);
        int number = NumberOf(kept);
        int[] numbered = join.InOrder ? [number] : [];
        Pipeline joining = Reading(null, [], [.. numbered, .. registers]) with { Joins = 1, Steps = [join.Of(table: 0, number: 0, live: [.. numbered, .. registers])], Referred = new bool[registers.Length + numbered.Length] };
        SpilledJoin entry = new(Ending(stage, at, whole with { Steps = whole.Steps[..step], Probe = null, Many = null }, kept, join.Keys, built, join.InOrder), gathered, built, kept, joining, null,
            [.. registers.Select((r, i) => (i + numbered.Length, ValueTypes.AsViews(types[r])))], join.InOrder);
        SourceColumn[] columns = [.. entry.Columns().Select((c, i) => c with { Register = registers[i] })];
        Pipeline behind = whole with { Source = null, Reads = -1, Enters = true, Columns = columns, Steps = rest, Part = BuildRows.All, Filter = null, InOrder = false, FromEnd = false, Window = null, ChecksOneRow = false, Entry = entry };
        return Placed(stage, at, behind, after: -1);
    }

    // The registers a join takes of the rows that probe, each once: those that go on, the keys, and what a nearest row is looked for by.
    private static KeptColumn[] KeptOf(Dictionary<int, IArrowType> goOn, int[] keys, int[] on, JoinSink sink) =>
        [.. goOn.Select(static t => new KeptColumn(t.Key, ValueTypes.AsViews(t.Value))).Concat(keys.Select((r, k) => new KeptColumn(r, ValueTypes.AsViews(sink.KeyTypes[k])))).Concat(on.Select(r => new KeptColumn(r, sink.OnType!))).DistinctBy(static k => k.Register)];

    // The register of a row's number: behind all others.
    private static int NumberOf(KeptColumn[] kept) => kept.Max(static k => k.Register) + 1;

    // The stage up to a cut: the pipelines that lead to it, the last one ending there.
    private static Stage Ending(Stage stage, int at, Pipeline last, KeptColumn[] kept, int[] keys, SpilledSide built, bool numbered)
    {
        ProbeSink sink = new(kept, [.. keys.Select(r => System.Array.FindIndex(kept, k => k.Register == r))], built.Sink!.KeyTypes, numbered);
        return new([.. stage.Pipelines[..at].Select((p, i) => stage.Route(i).Contains(at) ? p : None), last with { Next = -1, Output = sink.Inputs, Referred = [] }], sink);
    }

    // The stage with another pipeline at a cut, and none before it.
    private static Stage Placed(Stage stage, int at, Pipeline joined, int after) =>
        stage with { Pipelines = [.. stage.Pipelines.Select((p, i) => i == at ? joined : i == after || stage.Route(i).Contains(at) ? None : p)] };

    /// <summary>A pipeline no row enters.</summary>
    private static readonly Pipeline None = new(null, -1, false, -1, [], [], [], [], 0, 0, [], 0, BuildRows.All, null);

    /// <summary>A pipeline of the rows of an entry, that does nothing with them.</summary>
    public static Pipeline Reading(StageEntry? entry, SourceColumn[] columns, int[] output) =>
        new(null, -1, true, -1, columns, [], output, [], columns.Select(static c => c.Register + 1).Append(0).Max(), 0, [], 0, BuildRows.All, null) { Entry = entry };

    /// <summary>The columns of rows in a file as a pipeline has them that takes each into its own register.</summary>
    public static SourceColumn[] ColumnsOf(KeptColumn[] columns) => [.. columns.Select(static (c, i) => new SourceColumn(i, $"{i}", c.Type, c.Register))];

    /// <summary>The columns that go on, as those of a pipeline of their own.</summary>
    private SourceColumn[] Columns() => [.. Taken.Select(static (t, i) => new SourceColumn(i, $"{i}", t.Type, i))];

    public override IStageEntry Start(EngineOptions options) => new Reader(this, options);

    /// <summary>
    /// The joins of some partitions, one after another, each as the stages that do it: the build side's table, then the probe. One is enough where that table has room (<paramref name="most"/> bytes of rows).
    /// Else most of the rows are likely of one key, which no partitioning takes apart: the build side comes in parts then, and every row that probes looks in each of them. What asks whether
    /// there is any row of a key goes by the keys alone, each once: they are few.
    /// </summary>
    private IEnumerable<Stage[]> Of(PartitionedRuns probing, int low, int high, long most, SpillWatch? watch)
    {
        PartitionedEntry probes = new(probing, [.. probing.Of(low, high)]);
        (SpilledBatch Batch, int Start, int Length)[] rows = [.. Built.Runs.Of(low, high)];
        if (probes.Parts.Length == 0 && !GivesWithoutProbes || rows.Length == 0 && !GivesWithoutBuilt) yield break;
        List<(SpilledBatch, int, int)[]> parts = PartsOf(rows, most);
        if (parts.Count <= 1 || Built.Sink!.OnType is not null)
        {
            yield return Of(probes, new(Built.Runs, rows), Joining);
            yield break;
        }
        if (watch is not null) Interlocked.Increment(ref watch.Apart);
        if (Joining.Steps is [JoinStep step])
        {
            yield return [.. KeysOf(rows), .. Probing(probes, Joining with { Steps = [step.Of(table: 1, number: 0, step.Live)] }, null)];
            yield break;
        }
        foreach ((SpilledBatch, int, int)[] part in parts) yield return Of(probes, new(Built.Runs, part), Joining with { Probe = Joining.Probe! with { KeepsUnmatched = false } });
        if (Joining.Probe is not { KeepsUnmatched: true } left) yield break;
        // The rows without a match in any part: they look in a table without rows.
        JoinStep none = new(left.Keys, anti: true, number: 1, on: []) { Table = 1, Live = [.. Joining.Output, .. left.Keys], Next = NextUse.Result };
        yield return [.. KeysOf(rows), Building(new(Built.Runs, [])), .. Probing(probes, Joining with { Joins = 2, Steps = [none], Probe = left with { Table = 2, Marks = false } }, null)];
    }

    // The rows in parts of so many bytes, about: those of a batch together.
    private static List<(SpilledBatch, int, int)[]> PartsOf((SpilledBatch Batch, int Start, int Length)[] rows, long most)
    {
        List<(SpilledBatch, int, int)[]> parts = [];
        long held = 0;
        int from = 0;
        for (int r = 0; r < rows.Length; r++)
        {
            long bytes = rows[r].Batch.Bytes * rows[r].Length / rows[r].Batch.Rows;
            if (r > from && held + bytes > most)
            {
                parts.Add(rows[from..r]);
                (from, held) = (r, 0);
            }
            held += bytes;
        }
        parts.Add(rows[from..]);
        return parts;
    }

    // The table of rows of the build side, held whatever they take.
    public Stage Building(PartitionedEntry rows)
    {
        JoinSink whole = Built.Sink!.Whole();
        return new([Reading(rows, ColumnsOf(Built.Sink.Written), whole.Inputs)], whole);
    }

    // The keys of rows of the build side, each once, and a table of them.
    private Stage[] KeysOf((SpilledBatch, int, int)[] rows)
    {
        JoinSink built = Built.Sink!;
        KeptColumn[] keys = built.KeyColumns;
        AggregateSink once = new([.. keys.Select(static k => new GroupKey(k.Register, k.Type, StorageTypes.InBlocks(k.Type)))], [], inOrder: false);
        KeptColumn[] each = [.. keys.Select(static (k, c) => new KeptColumn(c, k.Type))];
        JoinSink table = new JoinSink([], each, built.KeyTypes, built.NullsEqual, marks: false).Whole();
        return [new([Reading(new PartitionedEntry(Built.Runs, rows), ColumnsOf(built.Written), once.Inputs)], once), new([Reading(null, ColumnsOf(each), table.Inputs) with { Reads = 0 }], table)];
    }

    private Stage[] Of(PartitionedEntry probes, PartitionedEntry built, Pipeline joining) => [Building(built), .. Probing(probes, joining, After)];

    // What looks for the rows that probe, and gives the join's in the columns of its schema.
    private Stage[] Probing(StageEntry probes, Pipeline joining, Pipeline? after)
    {
        SourceColumn[] kept = ColumnsOf(InOrder ? [.. Kept, new(NumberOf(Kept), Int64Type.Default)] : Kept);
        Pipeline probe = joining with { Entry = probes, Columns = kept, Registers = kept.Max(static c => c.Register) + 1, Next = 1 };
        // The number, where there is one, goes behind the others.
        (int Ordinal, IArrowType Type)[] taken = InOrder ? [.. Taken, (0, Int64Type.Default)] : Taken;
        Pipeline joined = new(null, -1, false, -1, [.. taken.Select(static (t, c) => new SourceColumn(t.Ordinal, $"{c}", t.Type, c))], [], [.. Enumerable.Range(0, taken.Length)], [], taken.Length, 0, [], 0, BuildRows.All, null);
        // (What comes after the probes enters behind them, and gives to the pipeline that takes what they give: it stands before that one.)
        return [new(after is null ? [probe, joined] : [probe with { Next = 2 }, after with { Next = 2 }, joined], null)];
    }

    /// <summary>Whether the rows that probe can be joined some at a time, by a table that has all rows of their keys: nothing is asked of the build side once all are done.</summary>
    public bool GoesByRows => After is null;

    /// <summary>What joins rows that probe, <paramref name="probes"/>, with a table that is there: the first stage, not to be run.</summary>
    public Stage[] ByTable(StageEntry probes) => [Building(new(Built.Runs, [])), .. Probing(probes, Joining, null)];

    public Schema Schema => field ??= KeptColumns.SchemaOf([.. Taken.Select(static t => new KeptColumn(-1, t.Type)), .. InOrder ? (KeptColumn[])[new(-1, Int64Type.Default)] : []]);

    // Whether rows may come of partitions of which one side has none.
    private bool GivesWithoutProbes => After is { Part: BuildRows.Unmatched };

    private bool GivesWithoutBuilt => Joining.Probe is { KeepsUnmatched: true } || Joining.Steps is [JoinStep { NeedsMatch: false }];

    private sealed class Reader(SpilledJoin join, EngineOptions options) : IStageEntry
    {
        private StageRun? _run; // of what comes before the join
        private SpilledSide? _probing;
        private List<(int Low, int High, long Bytes)> _ranges = [];
        private int _next;
        private IEnumerator<Stage[]>? _joins; // those of the partitions at hand
        private IBatchStream? _joined; // the one at hand
        private SharedRows? _sorted; // all rows, where they come in order
        private IStageEntry? _reading; // of those, where they are in a file
        private readonly ResidentPartitions? _resident = join.GoesByRows ? new(join, options) : null;

        public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
        {
            if (join.InOrder)
            {
                if (_sorted is null)
                {
                    await SortAsync(async, cancellationToken).ConfigureAwait(false);
                    if (_sorted!.Blocks is not SpilledRows spilled)
                    {
                        _sorted.Hold();
                        return _sorted;
                    }
                    _reading = spilled.Start(options);
                }
                return _reading is null ? null : await _reading.NextAsync(async, cancellationToken).ConfigureAwait(false);
            }
            if (await JoinAsync(async, cancellationToken).ConfigureAwait(false) is not { } batch) return null;
            int rows = batch.Length;
            return new(new KeptRows(batch), rows);
        }

        // Goes on with the rows that probe, until some of them can be joined already (true) or they are all there.
        private async ValueTask<bool> GatherAsync(bool async, CancellationToken cancellationToken)
        {
            _run ??= new(Cut(_resident is null ? join.Before : join.Before with { Sink = ((ProbeSink)join.Before.Sink!).With(_resident) }, join.Gathered), join.Gathered, null, options);
            while (await _run.StepAsync(async, cancellationToken).ConfigureAwait(false))
            {
                if (_resident?.HasRows == true) return true;
            }
            _probing = (SpilledSide)_run.Finish(cancellationToken);
            _run.Dispose();
            _run = null;
            _ranges = join.Built.Runs.Ranges(options.Memory!.Lot(More), beside: 0, _resident?.Taken);
            return _resident?.HasRows == true;
        }

        /// <summary>How many times larger than a lot the build side's rows of one partition may be before they are taken apart: every part is one more pass over the rows that probe.</summary>
        private const int LargerBy = 2;

        // The next rows of the join; null at the end.
        private async ValueTask<RecordBatch?> JoinAsync(bool async, CancellationToken cancellationToken)
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (_joined is not null)
                {
                    if (await _joined.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch) return batch;
                    _joined.Dispose();
                    _joined = null;
                }
                if (_joins?.MoveNext() == true)
                {
                    _joined = new ResultStream(_joins.Current, join.Schema, options);
                    continue;
                }
                if (_resident?.Join() is { } direct)
                {
                    _joined = direct;
                    continue;
                }
                if (_probing is null)
                {
                    await GatherAsync(async, cancellationToken).ConfigureAwait(false);
                    continue;
                }
                _resident?.Dispose(); // its table makes room for the others
                if (_next == _ranges.Count) return null;
                var (low, high, _) = _ranges[_next++];
                _joins = join.Of(_probing!.Runs, low, high, LargerBy * options.Memory!.Lot(More), options.Memory.Watch).GetEnumerator();
            }
        }

        private async ValueTask SortAsync(bool async, CancellationToken cancellationToken)
        {
            KeptColumn[] columns = [.. join.Schema.FieldsList.Select(static (f, c) => new KeptColumn(c, f.DataType))];
            using IGathering sorted = new SortSink(columns, [(columns[^1], default)]).Start(options);
            while (await JoinAsync(async, cancellationToken).ConfigureAwait(false) is { } batch) ((IOrderedSink)sorted).Append(batch);
            IRowBlocks rows = sorted.Finish(options.Workers, new())!;
            _sorted = new(rows, rows.Rows);
        }

        public void Dispose()
        {
            _reading?.Dispose();
            _sorted?.Release();
            _joined?.Dispose();
            _run?.Dispose();
            _probing?.Dispose();
            _resident?.Dispose();
            (_reading, _sorted, _joined, _run, _probing) = (null, null, null, null, null);
        }
    }
}

/// <summary>Some rows of batches in a file (<see cref="PartitionedRuns.Of"/>), as batches.</summary>
internal sealed record PartitionedEntry(PartitionedRuns Runs, (SpilledBatch Batch, int Start, int Length)[] Parts) : BatchEntry
{
    public override IBatchStream Open(EngineOptions options) => new Batches(Runs, Parts.AsEnumerable().GetEnumerator());

    private sealed class Batches(PartitionedRuns runs, IEnumerator<(SpilledBatch Batch, int Start, int Length)> parts) : IBatchStream
    {
        public Schema Schema => runs.Schema;

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!parts.MoveNext()) return null;
            var (batch, start, length) = parts.Current;
            RecordBatch whole = runs.Read(batch);
            if (length == whole.Length) return whole;
            // (A slice holds all of the batch: of a small part of it a copy is made.)
            using (whole) return length < whole.Length / 2 ? ArrowTake.Take(whole, [.. Enumerable.Range(start, length)], shareViewData: false) : ArrowBatches.SliceShared(whole.Schema, [.. whole.Arrays], start, length);
        }

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public void Dispose() => parts.Dispose();
    }
}
