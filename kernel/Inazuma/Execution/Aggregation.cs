using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>A key rows are grouped by: its register, the type of its values and how they are stored.</summary>
internal readonly record struct GroupKey(int Register, IArrowType Type, StorageType Storage);

/// <summary>A column a step over a group's rows reads (a key they are put in order by, a condition, the values taken once): its register, the type its values are kept as, and for a key its direction.</summary>
internal readonly record struct ListKey(int Register, IArrowType Type, SortKey Order);

/// <summary>What a step over the rows of a group does (<see cref="RowStep"/>).</summary>
internal enum RowStepKind : byte
{
    /// <summary>The rows a condition is true for stay (not those it is false or null for).</summary>
    Keep,

    /// <summary>Of rows with equal values the first stays (a null is a value).</summary>
    Once,

    /// <summary>The rows in the order of keys, as a sort puts rows: those equal in all of them as they were.</summary>
    Sort,

    /// <summary>Some rows by their number: from <see cref="RowStep.Offset"/> on (below 0: counted from the end), <see cref="RowStep.Length"/> at most.</summary>
    Slice,

    /// <summary>The rows from the last to the first.</summary>
    Reverse,
}

/// <summary>
/// A step over the rows of a group before their values are a list, over the rows the steps before it left, in the order
/// those put them (SEMANTICS.md, "A group's list over steps"). <paramref name="Columns"/>: the condition, the values
/// taken once, or the keys.
/// </summary>
internal sealed record RowStep(RowStepKind Kind, ListKey[] Columns, long Offset = 0, long Length = 0)
{
    /// <summary>Whether another is the same step over the same columns.</summary>
    public bool IsSameAs(RowStep other)
    {
        if (Kind != other.Kind || Offset != other.Offset || Length != other.Length || Columns.Length != other.Columns.Length) return false;
        for (int c = 0; c < Columns.Length; c++)
        {
            if (Columns[c].Register != other.Columns[c].Register || Columns[c].Order != other.Columns[c].Order) return false;
        }
        return true;
    }

    /// <summary>The same step over the columns under other numbers.</summary>
    public RowStep Over(Func<int, int> numbered) => this with { Columns = [.. Columns.Select(k => k with { Register = numbered(k.Register) })] };

    /// <summary>Whether two programs are one.</summary>
    public static bool AreSame(ReadOnlySpan<RowStep> some, ReadOnlySpan<RowStep> others)
    {
        if (some.Length != others.Length) return false;
        for (int s = 0; s < some.Length; s++)
        {
            if (!some[s].IsSameAs(others[s])) return false;
        }
        return true;
    }
}

/// <summary>
/// An aggregate of the values of a register (-1: of the rows). <paramref name="Digits"/> are the most an unscaled
/// decimal of its input has; <paramref name="Shown"/> is what it computes, in the plan's own columns.
/// </summary>
internal sealed record Aggregate(AggKind Kind, int Input, IArrowType InputType, int Digits, IArrowType Type, ScalarExpr Shown)
{
    /// <summary>Whether equal values count once (of a Count; null is one of them).</summary>
    public bool Distinct { get; init; }

    /// <summary>
    /// The register of a condition whose rows alone are the group's (of a list: `Implode` over `Filter`, the values of the rows it
    /// is true for; not of those it is false or null for); -1: every row.
    /// </summary>
    public int Keep { get; init; } = -1;

    /// <summary>
    /// The steps over a group's rows behind that condition, the first to run first (of a list: `Implode` over `SortBy`, `Slice`,
    /// `ReverseRows`, `Filter`): the list is of the rows they leave, in the order they put them. None: every row, in the order of the rows.
    /// </summary>
    public RowStep[] Steps { get; init; } = [];

    /// <summary>The one value whose rows alone it is of; null: every row. (Of kinds that pass over nulls, or count distinct values; not of lists.)</summary>
    public Cell? Cell { get; init; }

    /// <summary>Whether another is the same aggregate of the same rows: one state is both's.</summary>
    public bool IsSameAs(Aggregate other) => Cell == other.Cell && Input == other.Input && Kind.Equals(other.Kind) && Distinct == other.Distinct && Keep == other.Keep && RowStep.AreSame(Steps, other.Steps);

    /// <summary>
    /// Whether only a grouping computes it: each value counted once, all of a group's kept until the group has its rows, or those of the rows of a condition or in an
    /// order of its own.
    /// </summary>
    public bool ByGrouping => Distinct || Collects || Lists || Keep >= 0 || Steps.Length > 0;

    /// <summary>Whether it is the value of one row, the first or the last: the order of the rows tells which.</summary>
    public bool Picks => Kind.IsFirst || Kind.IsLast || Kind.IsFirstNonNull || Kind.IsLastNonNull;

    /// <summary>Whether it is a variance or its root: null over few values too, not over none alone.</summary>
    public bool Spreads => Kind.IsStd || Kind.IsVar;

    /// <summary>Whether it is of pairs of numbers, a struct of two: a covariance, a correlation, or of the line through them. Null over none, and what some are of too few or too equal ones.</summary>
    public bool Relates => Kind.IsRegression;

    /// <summary>Whether it is a statistic of doubles that are taken one by one (a skewness, a kurtosis, a careful sum, a product). Null over none, and what some are of too few or too equal ones.</summary>
    public bool Measures => Kind.IsNumbers;

    /// <summary>Whether it goes by how often each value comes.</summary>
    public bool CountsValues => Kind.IsMode || Kind.IsCounts;

    /// <summary>Whether it is picked from all the values of a group (a median, a quantile, the most frequent one): they are kept until the group has all its rows.</summary>
    public bool Collects => Kind.IsMedian || Kind.IsQuantile || Kind.IsMedianDeviation || CountsValues;

    /// <summary>Whether the order of the rows decides between values that are alike for it.</summary>
    public bool GoesByPlaces => Picks || Lists || Kind is AggKind.Counts { measure.IsMostFrequent: true };

    /// <summary>Which value a median or a quantile is.</summary>
    public static QuantileRule QuantileOf(AggKind kind) => kind is AggKind.Quantile quantile ? new(quantile.prob, quantile.interpolation.IsLinear) : new(0.5, between: true, apart: kind.IsMedianDeviation);

    /// <summary>By how many values fewer than there are a variance divides, and whether its root is asked for.</summary>
    public static (int Ddof, bool Root) SpreadOf(AggKind kind) => kind is AggKind.Std std ? (std.ddof, true) : (((AggKind.Var)kind).ddof, false);

    /// <summary>What an aggregate reads of doubles taken one by one.</summary>
    public static NumberStatistic StatisticOf(AggKind kind) => ((AggKind.Numbers)kind).measure.Tag switch
    {
        NumberMeasure.Tags.Skewness => NumberStatistic.Skewness,
        NumberMeasure.Tags.Kurtosis => NumberStatistic.Kurtosis,
        NumberMeasure.Tags.PopulationKurtosis => NumberStatistic.PopulationKurtosis,
        NumberMeasure.Tags.CarefulSum => NumberStatistic.Sum,
        NumberMeasure.Tags.CarefulMean => NumberStatistic.Mean,
        NumberMeasure.Tags.Product => NumberStatistic.Product,
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    /// <summary>Whether a statistic is read of a <see cref="Shape"/>; else of a <see cref="Tally"/>.</summary>
    public static bool IsOfShape(NumberStatistic statistic) => statistic is NumberStatistic.Skewness or NumberStatistic.Kurtosis or NumberStatistic.PopulationKurtosis;

    /// <summary>What an aggregate makes of the counts of values.</summary>
    public static CountRule RuleOf(AggKind kind) => ((AggKind.Counts)kind).measure switch
    {
        CountMeasure.MostFrequent frequent => new(CountStatistic.MostFrequent, frequent.most),
        { IsHistogram: true } => new(CountStatistic.Histogram),
        _ => new(CountStatistic.Entropy),
    };

    /// <summary>What an aggregate of pairs reads of them.</summary>
    public static RegressionMeasure MeasureOf(AggKind kind) => ((AggKind.Regression)kind).measure.Tag switch
    {
        PairMeasure.Tags.Covariance => RegressionMeasure.Covariance,
        PairMeasure.Tags.SampleCovariance => RegressionMeasure.SampleCovariance,
        PairMeasure.Tags.Correlation => RegressionMeasure.Correlation,
        PairMeasure.Tags.Slope => RegressionMeasure.Slope,
        PairMeasure.Tags.Intercept => RegressionMeasure.Intercept,
        PairMeasure.Tags.Determination => RegressionMeasure.Determination,
        PairMeasure.Tags.MeanX => RegressionMeasure.MeanX,
        PairMeasure.Tags.MeanY => RegressionMeasure.MeanY,
        PairMeasure.Tags.SquaresX => RegressionMeasure.SquaresX,
        PairMeasure.Tags.SquaresY => RegressionMeasure.SquaresY,
        PairMeasure.Tags.Products => RegressionMeasure.Products,
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    /// <summary>Whether it is the values of a group as a list, in the order of the rows, nulls among them: kept as those are, with the place of each.</summary>
    public bool Lists => Kind.IsList;
}

/// <summary>
/// The rows in groups of equal keys (without keys: one group, also of no rows) and aggregates of each: the columns of the
/// next stage are the keys, then the aggregates. The groups come in order of first appearance where <paramref name="inOrder"/>
/// asks for it, else in any.
/// </summary>
internal sealed class AggregateSink(GroupKey[] keys, Aggregate[] aggregates, bool inOrder, IReadOnlySet<int>? read = null) : StageSink, IGroupingSink
{
    public GroupKey[] Keys => keys;

    public Aggregate[] Aggregates => aggregates;

    /// <summary>Whether it is of groups made from others, of more keys.</summary>
    private bool IsLevel { get; init; }

    /// <summary>What tells the partition of a group, for all tables of one run; null: all its keys.</summary>
    public KeyLead? Lead { get; init; }

    /// <summary>How the keys are put into one number, for all tables of one run; null: they are not.</summary>
    public KeyPacking? Packing { get; init; }

    private static bool Packs(IArrowType type) => !ValueTypes.IsBytes(type) && StorageTypes.InBlocks(type) is var storage && !StorageTypes.IsNested(storage) && KeyLayout.Packs(KeyKinds.Of(type, out _));

    /// <summary>The columns someone reads, the keys first; null: all.</summary>
    public IReadOnlySet<int>? ReadColumns => read;

    /// <summary>Whether anyone reads an aggregate.</summary>
    public bool Reads(int aggregate) => read?.Contains(keys.Length + aggregate) != false;

    /// <summary>Whether the groups must come in order of first appearance.</summary>
    public bool InOrder => inOrder && (keys.Length > 0 || IsLevel);

    /// <summary>Whether the places of the rows are needed: for that, or to find a first or a last one.</summary>
    public bool ReadsOrder => InOrder || _byRows;

    // Whether an aggregate that is read goes by a row of its group, or keeps its rows.
    private readonly bool _byRows = aggregates.Where((a, i) => a.GoesByPlaces && read?.Contains(keys.Length + i) != false).Any();

    public override int[] Inputs => _inputs ??=
        [.. keys.Select(static k => k.Register).Concat(aggregates.Where((a, i) => a.Input >= 0 && Reads(i)).SelectMany(static a => (int[])[a.Input, .. a.Keep >= 0 ? [a.Keep] : (ReadOnlySpan<int>)[], .. a.Cell is { } cell ? [cell.Register] : (ReadOnlySpan<int>)[], .. a.Steps.SelectMany(static s => s.Columns).Select(static k => k.Register)])).Distinct()];

    private int[]? _inputs;

    public override StageSink Pruned(IReadOnlySet<int> read) => new AggregateSink(keys, aggregates, inOrder, read);

    /// <summary>The same for groups made from this one's by some of its keys: a state of either is one of the other's.</summary>
    public AggregateSink OfLevel(int[] of) => new([.. of.Select(k => keys[k])], aggregates, inOrder,
        read is null ? null : read.Where(c => c >= keys.Length).Select(c => c - keys.Length + of.Length).ToHashSet()) { IsLevel = true, _inputs = Inputs };

    /// <summary>The aggregates of the rows of one value each, by what numbers the values; for each aggregate which set it is of and which aggregate of a cell (-1: none).</summary>
    public SinkCells Cells => _cells ??= CellsOf();

    private SinkCells? _cells; // (made by whichever thread asks first, or by several)

    private SinkCells CellsOf()
    {
        var of = new (int, int)[aggregates.Length];
        of.AsSpan().Fill((-1, -1));
        List<CellSet> sets = [];
        foreach (var asked in aggregates.Index().Where(a => a.Item.Cell is not null && Reads(a.Index)).GroupBy(static a => a.Item.Cell!.Value.Register))
        {
            List<Aggregate> own = [];
            foreach (var (number, aggregate) in asked)
            {
                Aggregate ofCell = aggregate with { Cell = null };
                int known = own.FindIndex(ofCell.IsSameAs);
                if (known < 0)
                {
                    known = own.Count;
                    own.Add(ofCell);
                }
                of[number] = (sets.Count, known);
            }
            sets.Add(new(Inputs.IndexOf(asked.Key), asked.First().Item.Cell!.Value.Places, new([], [.. own], false) { _inputs = Inputs }));
        }
        return new([.. sets], of);
    }

    public override IGathering Start() => new AggregateTable(this);

    public override bool Merges => true;

    /// <summary>Of all rows as one group the distinct values are counted by groupings of their own: many threads' then are put together by partitions, side by side, and may be written to a file.</summary>
    public override StageSink ForRun() => keys.Length == 0 && !IsLevel && aggregates.Where((a, i) => DistinctsSink.Counts(a) && Reads(i)).Any() ? new DistinctsSink(this)
        : keys.Length > 1 && Lead is null && keys.All(static k => Packs(k.Type)) ? new AggregateSink(keys, aggregates, inOrder, read) { IsLevel = IsLevel, _inputs = _inputs, Packing = new() }
        : this;

    AggregateSink[] IGroupingSink.Ways => [this];

    IPartialGathering IGroupingSink.RowsAlone() => new PartitionedRows(this);

    IPartialGathering IGroupingSink.Alone(int way, AggregateTable table) => table;

    IPartialGathering IGroupingSink.Of(IPartialGathering part, int way) => part;

    bool IGroupingSink.Take(IPartialGathering part, int way) => false;

    SpilledGroups IGroupingSink.Spilled(PartitionedRuns[] runs, IReadOnlyList<IPartialGathering> parts, QueryMemory memory, int threads) => new GroupedSpill(this, runs[0], parts, memory, threads);
}

/// <summary>
/// The groups seen so far and what their aggregates need: the rows of each, the nulls of each input, and sums and
/// extremes by kind. Counts are rows less nulls, and an aggregate over no values is told by them; equal states are kept
/// once. First and last values (<see cref="Picked"/>) go by the places of the rows. One thread's at a time; what it holds
/// as rows any number may read. Groups are numbered as they appear; the first row of each is known too where their order is
/// asked for, and they are put in it at the end.
/// </summary>
internal sealed unsafe partial class AggregateTable : IPartialGathering, IRowBlocks
{
    private readonly AggregateSink _sink;
    private readonly int[] _keyInputs; // where each key and
    private readonly int[] _inputs;    // each aggregate's values lie among the blocks appended (-1: it has none, or is not read)
    private readonly IArrowType[] _keyTypes;
    private readonly KeyGroups? _groups;
    private int[]? _starts; // once it is partitioned: where the groups of each partition start
    private readonly GroupCounts _rows; // of each group where an aggregate goes by it
    private readonly GroupCounts?[] _nulls; // by input; null: it has none so far
    private readonly WideSums _wide = new();
    private readonly NarrowSums _narrow = new();
    private readonly Sums<long> _longs = new();
    private readonly Sums<double> _doubles = new();
    private readonly Deviations _deviations = new();
    private readonly Regressions _regressions = new();
    private readonly Numbers<Shape> _shapes = new();
    private readonly Numbers<Tally> _tallies = new();
    private readonly List<Extremes> _extremes = [];
    private readonly List<Distincts> _distincts = [];
    private readonly List<Collected> _collected = []; // by input: all its values, for the medians and quantiles
    private readonly List<(Collected Values, int Pick)> _quantiles = []; // each of those: what it is picked from, and which pick of them it is
    private readonly List<Picked> _picked = []; // one for each way to choose a row: where the groups' order is asked for the first is by their first rows
    private readonly List<ValueSlots> _values = []; // what they take of those rows
    private readonly bool[] _countsNulls; // by input: whether an aggregate asks how many there are
    private Int128 _row;         // the next row's place in the order of all: its morsel's number, then its own there
    private long _newest = -1;  // the last morsel begun so far: a later one opens groups, and is the first row of no other
    private bool _late;         // whether the rows at hand are of one before that
    private readonly int[] _states; // where each aggregate's state is among those of its kind
    private readonly int[] _conditions; // the columns of the conditions whose rows alone some states take, each once
    private int _count; // the groups whose states are there
    private readonly bool _isOne; // whether all rows are one group

    public AggregateTable(AggregateSink sink) : this(sink, sink.Keys.Length > 0 ? new(sink.Keys.Length) { Lead = sink.Lead, Packing = sink.Packing } : null)
    {
    }

    // (`isCells`: without keys, but of as many groups as its owner says.)
    private AggregateTable(AggregateSink sink, KeyGroups? groups, bool isCells = false)
    {
        _sink = sink;
        _isOne = groups is null && !isCells;
        _keyInputs = [.. sink.Keys.Select(k => sink.Inputs.IndexOf(k.Register))];
        _keyTypes = [.. sink.Keys.Select(static k => k.Type)];
        _inputs = [.. sink.Aggregates.Select((a, i) => a.Input >= 0 && a.Cell is null && sink.Reads(i) ? sink.Inputs.IndexOf(a.Input) : -1)];
        _nulls = new GroupCounts?[sink.Inputs.Length];
        _rows = new(sink.Aggregates.Where((a, i) => a.Cell is null && sink.Reads(i) && GoesByRows(a)).Any());
        _countsNulls = [.. sink.Inputs.Select((_, input) => sink.Aggregates.Where((a, i) => _inputs[i] == input && !a.Picks && !a.Distinct && !a.Spreads && !a.Relates && !a.Measures && !a.Lists).Any())];
        if (sink.InOrder) _ = PickedBy(false, -1, -1, []);
        _states = [.. sink.Aggregates.Select((a, i) => _inputs[i] < 0 ? -1 : StateOf(a, _inputs[i], a.Keep < 0 ? -1 : sink.Inputs.IndexOf(a.Keep), [.. a.Steps.Select(s => s.Over(r => sink.Inputs.IndexOf(r)))]))];
        _conditions = [.. _picked.Select(static p => p.Keep).Concat(_distincts.Select(static d => d.Keep)).Concat(_collected.OfType<Listed>().Select(static l => l.Keep)).Where(static k => k >= 0).Distinct()];
        _groups = groups;
        _cells = [.. Enumerable.Range(0, sink.Cells.Sets.Length).Select(CellsOf)];
        if (_isOne) Grow(1);
    }

    // Whether the value of an aggregate asks how many rows its group has: a count, a mean, and one that is null over no values.
    private static bool GoesByRows(Aggregate a) => !a.Distinct && !a.Picks && !a.Spreads && !a.Relates && !a.Measures && !a.Kind.IsSum && !a.Kind.IsList;

    private int StateOf(Aggregate aggregate, int input, int keep, RowStep[] steps)
    {
        AggKind kind = aggregate.Kind;
        if (aggregate.Distinct)
        {
            int counted = _distincts.FindIndex(d => d.Input == input && d.Keep == keep);
            if (counted >= 0) return counted;
            _distincts.Add(new(input, keep, aggregate.InputType));
            return _distincts.Count - 1;
        }
        if (aggregate.Collects || aggregate.Lists)
        {
            Collected? values = _collected.Find(c => c.Input == input && c is Listed == aggregate.Lists && c is Modes == aggregate.CountsValues && (c is not Listed listed || listed.Keep == keep && RowStep.AreSame(listed.Steps, steps)));
            if (values is null)
            {
                _collected.Add(values = aggregate.Lists ? new Listed(input, keep, steps, ((ListType)aggregate.Type).ValueDataType, !_isOne, aggregate.Shown)
                    : aggregate.CountsValues ? new Modes(input, aggregate.InputType, !_isOne)
                    : ValueTypes.Visit<CollectedOf, Collected>(aggregate.InputType, new(input, !_isOne, aggregate.Shown)));
            }
            _quantiles.Add((values, values.Of(kind)));
            return _quantiles.Count - 1;
        }
        if (aggregate.Spreads) return _deviations.Of(input, ValueTypes.Visit<Converter<double>, Loader<double>>(aggregate.InputType, default));
        if (aggregate.Relates) return _regressions.Of(input);
        if (aggregate.Measures) return Aggregate.IsOfShape(Aggregate.StatisticOf(kind)) ? _shapes.Of(input) : _tallies.Of(input);
        if (kind.IsMean) return _doubles.Of(input, ValueTypes.Visit<Converter<double>, Loader<double>>(aggregate.InputType, default));
        if (kind.IsSum || kind.IsSumOrNull)
        {
            return aggregate.InputType switch
            {
                Decimal128Type => _wide.Of(input, aggregate.Digits),
                Decimal64Type => _narrow.Of(input, aggregate.Digits),
                HalfFloatType or FloatType or DoubleType => _doubles.Of(input, ValueTypes.Visit<Converter<double>, Loader<double>>(aggregate.InputType, default)),
                BooleanType => _longs.Of(input, new BooleanLoader()),
                _ => _longs.Of(input, ValueTypes.Visit<Converter<long>, Loader<long>>(aggregate.InputType, default)),
            };
        }
        if (kind.IsCount || kind.IsLen) return -1;
        StorageType storage = StorageTypes.InBlocks(aggregate.InputType);
        if (aggregate.Picks)
        {
            PickedBy(kind.IsLast || kind.IsLastNonNull, kind.IsFirstNonNull || kind.IsLastNonNull ? input : -1, keep, steps is [{ Kind: RowStepKind.Sort, Columns: var by }] ? by : []).Values.Add((input, _values.Count));
            _values.Add(ValueSlots.Create(aggregate.InputType));
            return _values.Count - 1;
        }
        int known = _extremes.FindIndex(e => e.Input == input && e.Kind.Equals(kind));
        if (known >= 0) return known;
        _extremes.Add(storage == StorageType.Views ? new TextExtremes(kind, input)
            : storage == StorageType.Bit ? new BitExtremes(kind, input)
            : ValueTypes.Visit<ExtremesOf, Extremes>(aggregate.InputType, new(kind, input)));
        return _extremes.Count - 1;
    }

    public void Begin(long number, IPartialGathering? after = null)
    {
        _late = number < _newest;
        _newest = Math.Max(_newest, number);
        _row = PlaceOf(number, after);
    }

    /// <summary>The place of the next row of a morsel in the order of all rows: of its first one, or behind those that <paramref name="after"/> took.</summary>
    public static Int128 PlaceOf(long number, IPartialGathering? after) => after switch
    {
        AggregateTable table => table._row,
        PartitionedRows rows => rows.NextPlace,
        _ => (Int128)number << 64,
    };

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => Append(columns, length, null, scratch);

    /// <summary>Appends rows; with <paramref name="places"/> those they have in the order of all, else they come after one another. <paramref name="groupOf"/> takes the group of each, where someone asks.</summary>
    /// <remarks>Not inlined: the loops that are, here, would share their registers with all that the caller does.</remarks>
    [MethodImpl(MethodImplOptions.NoInlining)]
    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, Int128* places, BlockScratch scratch, int* groupOf = null)
    {
        // The group of each row, or the one group of them all.
        int* groups = null;
        int only = 0, known = _count;
        if (_groups is not null)
        {
            Span<ColumnBlock> keys = scratch.Rent<ColumnBlock>(_keyInputs.Length);
            bool constant = true;
            for (int k = 0; k < keys.Length; k++)
            {
                keys[k] = columns[_keyInputs[k]];
                constant &= keys[k].Encoding == BlockEncoding.Constant || keys[k].Storage == StorageType.Null;
            }
            if (constant)
            {
                foreach (ref ColumnBlock key in keys) key.Length = 1;
                _groups.Assign(keys, _keyTypes, new(ref only), scratch);
                if (groupOf != null) new Span<int>(groupOf, length).Fill(only);
            }
            else
            {
                groups = groupOf != null ? groupOf : scratch.RentPointer<int>(length);
                _groups.Assign(keys, _keyTypes, new(groups, length), scratch);
            }
            Grow(_groups.Count);
        }
        Add(columns, length, groups, only, known, places, scratch);
    }

    /// <summary>
    /// Appends rows that come group after group, for whoever knows where each group starts: <paramref name="starts"/> are the rows of
    /// the block, ascending, that begin a group, a new one each; the rows above the first of them are of the last group there is. A table
    /// takes all its rows this way or none: a key is looked for nowhere (rows of one that come apart are two groups), and such a table is
    /// only read, never merged with others or partitioned.
    /// </summary>
    /// <exception cref="ArgumentException">Rows of the last group, and there is none.</exception>
    [MethodImpl(MethodImplOptions.NoInlining)]
    public void AppendRuns(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<int> starts, BlockScratch scratch)
    {
        if (_groups is null) throw new InvalidOperationException("Rows without keys are one group: none begins.");
        int known = _count;
        if (known == 0 && (starts.IsEmpty || starts[0] != 0)) throw new ArgumentException("The first rows of a table begin a group.", nameof(starts));
        // Each group has a row here: one that began at none, or twice, would have its states read where none were written.
        int above = -1;
        foreach (int start in starts)
        {
            if (start <= above || start >= length) throw new ArgumentException($"A group begins at row {start} of {length}, after one at {above}.", nameof(starts));
            above = start;
        }
        if (!starts.IsEmpty)
        {
            Span<ColumnBlock> keys = scratch.Rent<ColumnBlock>(_keyInputs.Length);
            for (int k = 0; k < keys.Length; k++)
            {
                keys[k] = columns[_keyInputs[k]];
                if (starts.Length == 1 && starts[0] == 0) keys[k].Length = 1; // one key to read, not a block to make flat
            }
            _groups.Append(keys, _keyTypes, starts, scratch);
            Grow(_groups.Count);
        }
        // One group: the last there is, or the one that begins with the block.
        if (starts.IsEmpty || starts.Length == 1 && starts[0] == 0)
        {
            Add(columns, length, null, _count - 1, known, null, scratch);
            return;
        }
        // Group numbers go on from the last there was.
        int* groups = scratch.RentPointer<int>(length);
        if (starts.Length == length)
        {
            for (int row = 0; row < length; row++) groups[row] = known + row; // every row a group
        }
        else if (starts.Length * RunToFill > length)
        {
            // Short runs: row by row, the next start beside it.
            int group = known - 1, next = 0;
            fixed (int* begin = starts)
            {
                for (int row = 0; row < length; row++)
                {
                    int begins = next < starts.Length && begin[next] == row ? 1 : 0;
                    group += begins;
                    next += begins;
                    groups[row] = group;
                }
            }
        }
        else
        {
            int group = known - 1, row = 0;
            foreach (int start in starts)
            {
                new Span<int>(groups + row, start - row).Fill(group++);
                row = start;
            }
            new Span<int>(groups + row, length - row).Fill(group);
        }
        Add(columns, length, groups, 0, known, null, scratch);
    }

    /// <summary>The rows a group has on average from which the numbers of a block's groups are written a run at a time.</summary>
    private const int RunToFill = 16;

    /// <summary>
    /// Makes room for the states and keys of <paramref name="groups"/> groups, of a table without rows yet, where whoever fills it knows
    /// about how many will come: none is copied as the groups are made. (Numbers only: strings grow as they come.)
    /// </summary>
    public void Expect(int groups)
    {
        // (More than a query holds: left to the groups that come to say so.)
        if (_count > 0 || groups <= 0 || StatesOf(_sink, groups) > System.Array.MaxLength) return;
        _groups?.Reserve(groups);
        for (int s = 0; s < _cells.Length; s++) _cells[s].Expect(groups * _sink.Cells.Sets[s].Width);
        _rows.Reserve(groups);
        _wide.Reserve(groups);
        _narrow.Reserve(groups);
        _longs.Reserve(groups);
        _doubles.Reserve(groups);
        _deviations.Reserve(groups);
        _regressions.Reserve(groups);
        _shapes.Reserve(groups);
        _tallies.Reserve(groups);
        foreach (Extremes extremes in _extremes)
        {
            if (extremes is not TextExtremes) extremes.Reserve(groups, 0);
        }
        foreach (Picked picked in _picked) picked.Places.Reserve(groups);
    }

    // The rows of a block into the states of their groups: of `groups`, or all of `only`. With `listed` the states that keep the values of rows take those of these rows alone.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Add(ReadOnlySpan<ColumnBlock> columns, int length, int* groups, int only, int known, Int128* places, BlockScratch scratch, ulong* listed = null)
    {
        if (_part != TablePart.Distincts)
        {
            if (groups == null) _rows.Add(only, length);
            else _rows.Add(groups, length);
            for (int i = 0; i < _nulls.Length; i++) CountNulls(i, columns[i], groups, only, scratch);
            _wide.Add(columns, groups, only, length, scratch);
            _narrow.Add(columns, groups, only, length, scratch);
            _longs.Add(columns, groups, only, length, scratch);
            _doubles.Add(columns, groups, only, length, scratch);
            _deviations.Add(columns, groups, only, length, scratch);
            _regressions.Add(columns, groups, only, length, scratch);
            _shapes.Add(columns, groups, only, length, scratch);
            _tallies.Add(columns, groups, only, length, scratch);
            foreach (Extremes extremes in _extremes) extremes.Add(columns[extremes.Input], groups, only, length, scratch);
        }
        // The rows each condition is true for (not by nulls: a value of theirs may be a null of its own), once for all the states that go
        // by it: every word is written.
        int words = Masks.Words(length);
        ulong* conditions = _conditions.Length == 0 || length == 0 ? null : scratch.RentPointer<ulong>(_conditions.Length * words);
        if (conditions != null)
        {
            for (int c = 0; c < _conditions.Length; c++) BlockKernels.LoadTrue(columns[_conditions[c]], new(conditions + (long)c * words, words), scratch);
        }
        if (_part != TablePart.Others)
        {
            foreach (Distincts distincts in _distincts) distincts.Add(columns[distincts.Input], listed != null ? listed : True(distincts.Keep), groups, only, length, scratch);
        }
        foreach (Collected collected in _collected)
        {
            if (_part == TablePart.Distincts) break;
            if (collected is Listed lists) lists.Add(columns, True(lists.Keep), groups, only, length, _row, places, scratch);
            else collected.Add(listed == null ? columns[collected.Input] : Among(columns[collected.Input], listed, scratch), groups, only, length, _row, places, scratch);
        }
        foreach (Picked picked in _picked) Pick(picked, columns, True(picked.Keep), groups, only, length, known, places, scratch);
        if (_cells.Length > 0) AddCells(columns, length, groups, only, known, places, scratch);
        _row += length;

        // Those of the condition in a column, for the states to read; null: there is none (or no row).
        ulong* True(int keep) => keep < 0 || conditions == null ? null : conditions + (long)_conditions.AsSpan().IndexOf(keep) * words;
    }

    // No rows yet, the memory kept.
    private void Clear()
    {
        _groups?.Clear();
        _rows.Clear();
        foreach (GroupCounts? nulls in _nulls) nulls?.Clear();
        _wide.Clear();
        _narrow.Clear();
        foreach (Distincts distincts in _distincts) distincts.Clear();
        foreach (Collected collected in _collected) collected.Clear();
        foreach (Extremes extremes in _extremes) extremes.Clear();
        foreach (ValueSlots values in _values) values.Clear();
        foreach (AggregateTable cells in _cells) cells.Clear();
        (_count, _newest) = (0, -1);
        if (_isOne) Grow(1);
    }

    // The nulls of an input by group, counted from now on.
    private GroupCounts NullsOf(int input)
    {
        if (_nulls[input] is { } counts) return counts;
        _nulls[input] = counts = new();
        counts.Grow(0, _count);
        return counts;
    }

    private void CountNulls(int input, in ColumnBlock block, int* groups, int only, BlockScratch scratch)
    {
        if (block.AllValid && block.Encoding != BlockEncoding.Dictionary || !_countsNulls[input]) return;
        NullsOf(input).AddNulls(block, groups, only, scratch);
    }

    private void Grow(int count)
    {
        if (count == _count) return;
        Check(_sink, count);
        _rows.Grow(_count, count);
        foreach (GroupCounts? nulls in _nulls) nulls?.Grow(_count, count);
        _wide.Grow(_count, count);
        _narrow.Grow(_count, count);
        _longs.Grow(_count, count);
        _doubles.Grow(_count, count);
        _deviations.Grow(_count, count);
        _regressions.Grow(_count, count);
        _shapes.Grow(_count, count);
        _tallies.Grow(_count, count);
        foreach (Extremes extremes in _extremes) extremes.Grow(_count, count);
        foreach (Distincts distincts in _distincts) distincts.Grow(_count, count);
        foreach (Picked picked in _picked) picked.Grow(_count, count);
        foreach (ValueSlots values in _values) values.Grow(_count, count);
        for (int s = 0; s < _cells.Length; s++) _cells[s].Grow(count * _sink.Cells.Sets[s].Width);
        _count = count;
    }

    private static void Check(AggregateSink sink, long groups)
    {
        if (StatesOf(sink, groups) > System.Array.MaxLength) throw new NotSupportedException($"{groups} groups of {sink.Aggregates.Length} aggregates are more than a query holds.");
    }

    // The states of so many groups, at most: cells hold more than are read.
    private static long StatesOf(AggregateSink sink, long groups)
    {
        long states = groups * Math.Max(1, sink.Aggregates.Length);
        foreach (CellSet set in sink.Cells.Sets) states = Math.Max(states, groups * set.Width * set.Sink.Aggregates.Length);
        return states;
    }

    /// <summary>What is thrown for a sum of decimals that none holds.</summary>
    public static OverflowException TooLarge(ScalarExpr shown) => new($"A total has more than the {DecimalMath.MaxDigits} digits a decimal holds: {ExactExpressions.Text(shown)}");

    private static T* Pointer<T>(NativeArray<T> array) where T : unmanaged => array.Pointer;

    private static void Extend<T>(NativeArray<T> states, int from, int to, T initial) where T : unmanaged
    {
        states.Grow(to, from);
        states.AsSpan(from, to - from).Fill(initial);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // The groups as rows

    public IRowBlocks Finish(int threads, StopFlag stop)
    {
        Settle(threads);
        return this;
    }

    /// <summary>Puts the groups in order where that is asked for, and lets go of what only more rows would need.</summary>
    public void Settle(int threads)
    {
        // Those of one thread, or of few rows, are in order already.
        using NativeArray<int>? order = _sink.InOrder && !_picked[0].Places.InOrder(_count) ? new(Math.Max(1, _count)) : null;
        Span<int> groups = order is null ? default : order.AsSpan(0, _count);
        if (order is not null) _picked[0].Places.Sort(groups, threads);
        SettleStates(groups, order is not null, threads);
        SettleCells(groups, threads);
    }

    // The states put in `order`, which may leave groups out, where they are not in it.
    private void SettleStates(ReadOnlySpan<int> order, bool reorders, int threads)
    {
        // The medians and quantiles are picked first: it is they that are put in order then, not the values they come from.
        foreach (Collected collected in _collected) collected.Pick(_count, threads);
        // Let go before the states are put in order, which takes memory of its own.
        foreach (Picked picked in _picked) picked.Dispose();
        // The states are put in order, not what is made of them: that is worked out for the groups someone reads.
        if (reorders) Renumber(order, places: false, threads);
        foreach (Distincts distincts in _distincts) distincts.Settle();
        foreach (Collected collected in _collected) collected.Settle();
    }

    private const int Step = 2048;

    int IPartialGathering.Rows
    {
        get
        {
            int rows = Math.Max(_count, CellRows);
            rows = Math.Max(rows, Kept);
            foreach (AggregateTable cells in _cells) rows = Math.Max(rows, cells.Kept);
            return rows;
        }
    }

    public long Held
    {
        get
        {
            long bytes = _groups?.TextBytes ?? 0;
            bytes += TextBytes;
            foreach (AggregateTable cells in _cells) bytes += cells.TextBytes;
            return Math.Max(((IPartialGathering)this).Rows, bytes / IPartialGathering.BytesOfARow);
        }
    }

    // The most values that one of its states keeps.
    private int Kept
    {
        get
        {
            int kept = 0;
            foreach (Distincts distincts in _distincts) kept = Math.Max(kept, distincts.Pairs);
            foreach (Collected collected in _collected) kept = Math.Max(kept, collected.Count);
            return kept;
        }
    }

    // The bytes of the strings among the states.
    private long TextBytes
    {
        get
        {
            long bytes = 0;
            foreach (ValueSlots values in _values) bytes += values.BytesUsed;
            foreach (Extremes extremes in _extremes) bytes += extremes.BytesUsed;
            foreach (Distincts distincts in _distincts) bytes += distincts.BytesUsed;
            foreach (Collected collected in _collected) bytes += collected.BytesUsed;
            return bytes;
        }
    }

    int IRowBlocks.Rows => _count;

    public long Items(int column, int start, int length) =>
        column - _sink.Keys.Length is >= 0 and var number && _sink.Aggregates[number].Lists ? ((Listed)_quantiles[_states[number]].Values).Items(start, length) : 0;

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
    {
        if (column < _sink.Keys.Length) return _groups!.Keys(column, start, length, _sink.Keys[column].Storage, scratch);
        int number = column - _sink.Keys.Length;
        Aggregate aggregate = _sink.Aggregates[number];
        if (aggregate.Cell is { } cell && _sink.Cells.Of[number] is var (set, own)) return _cells[set].Block(own, cell.Place * _count + start, length, scratch);
        AggKind kind = aggregate.Kind;
        bool byRows = GoesByRows(aggregate);
        ReadOnlySpan<long> rows = byRows ? _rows.Read(start, length, scratch) : default, nulls = byRows && _inputs[number] >= 0 && _nulls[_inputs[number]] is { } counts ? counts.Read(start, length, scratch) : default;
        if (kind.IsLen || kind.IsCount)
        {
            uint* result = scratch.RentPointer<uint>(length);
            ReadOnlySpan<long> distinct = aggregate.Distinct ? _distincts[_states[number]].Counts(start, length) : default;
            for (int i = 0; i < length; i++)
            {
                long values = aggregate.Distinct ? distinct[i] : rows[i] - (nulls.IsEmpty ? 0 : nulls[i]);
                result[i] = CountOf(values, aggregate.Shown);
            }
            return ColumnBlock.Flat(StorageType.UInt32, result, null, length);
        }
        if (aggregate.Picks) return _values[_states[number]].Read(start, length, scratch);
        if (aggregate.Spreads) return _deviations.Read(_states[number], start, length, kind, scratch);
        if (aggregate.Relates) return _regressions.Read(_states[number], start, length, kind, scratch);
        if (aggregate.Measures)
        {
            return Aggregate.IsOfShape(Aggregate.StatisticOf(kind)) ? _shapes.Read(_states[number], start, length, kind, scratch) : _tallies.Read(_states[number], start, length, kind, scratch);
        }
        ColumnBlock block = aggregate.Collects || aggregate.Lists ? _quantiles[_states[number]].Values.Read(_quantiles[_states[number]].Pick, start, length, scratch)
            : kind.IsMean ? Means(_states[number], start, rows, nulls, scratch)
            : !kind.IsSum && !kind.IsSumOrNull ? _extremes[_states[number]].Read(start, length, scratch)
            : aggregate.InputType switch
            {
                Decimal128Type => _wide.Read(_states[number], start, length, aggregate.Shown, scratch),
                Decimal64Type => _narrow.Read(_states[number], start, length, scratch),
                HalfFloatType => _doubles.Read<Half>(_states[number], start, length, scratch),
                FloatType => _doubles.Read<float>(_states[number], start, length, scratch),
                DoubleType => _doubles.Read<double>(_states[number], start, length, scratch),
                _ => StorageTypes.Of(aggregate.Type) switch // the sum wraps in its type
                {
                    StorageType.Int32 => _longs.Read<int>(_states[number], start, length, scratch),
                    StorageType.UInt32 => _longs.Read<uint>(_states[number], start, length, scratch),
                    StorageType.UInt64 => _longs.Read<ulong>(_states[number], start, length, scratch),
                    _ => _longs.Read<long>(_states[number], start, length, scratch),
                },
            };
        if (kind.IsSum || kind.IsList) return block; // (a list of no values is one without items)
        // Null over no values.
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        for (int i = 0; i < length; i++) valid[i >> 6] |= (rows[i] > (nulls.IsEmpty ? 0 : nulls[i]) ? 1UL : 0) << (i & 63);
        if (Masks.IsFull(valid, length)) return block;
        fixed (ulong* bits = valid) block.Valid = bits; // scratch: native memory, whose address holds
        return block;
    }

    /// <summary>A number of rows as a count.</summary>
    /// <exception cref="OverflowException">There are too many.</exception>
    public static uint CountOf(long rows, ScalarExpr shown) => rows <= uint.MaxValue ? (uint)rows : throw new OverflowException($"A count of {rows} rows is outside the range of UInt32: {ExactExpressions.Text(shown)}");

    private ColumnBlock Means(int state, int start, ReadOnlySpan<long> rows, ReadOnlySpan<long> nulls, BlockScratch scratch)
    {
        ColumnBlock means = _doubles.Read<double>(state, start, rows.Length, scratch);
        double* values = (double*)means.Values;
        for (int i = 0; i < rows.Length; i++) values[i] /= rows[i] - (nulls.IsEmpty ? 0 : nulls[i]);
        return means;
    }

    public void Dispose()
    {
        _groups?.Dispose();
        _rows.Dispose();
        foreach (GroupCounts? nulls in _nulls) nulls?.Dispose();
        _wide.Dispose();
        _narrow.Dispose();
        _longs.Dispose();
        _doubles.Dispose();
        _deviations.Dispose();
        _regressions.Dispose();
        _shapes.Dispose();
        _tallies.Dispose();
        foreach (Extremes extremes in _extremes) extremes.Dispose();
        foreach (Distincts distincts in _distincts) distincts.Dispose();
        foreach (Collected collected in _collected) collected.Dispose();
        foreach (Picked picked in _picked) picked.Dispose();
        foreach (ValueSlots values in _values) values.Dispose();
        foreach (AggregateTable cells in _cells) cells.Dispose();
    }
}
