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

    /// <summary>Whether another is the same aggregate of the same rows: one state is both's.</summary>
    public bool IsSameAs(Aggregate other) => Input == other.Input && Kind.Equals(other.Kind) && Distinct == other.Distinct && Keep == other.Keep && RowStep.AreSame(Steps, other.Steps);

    /// <summary>Whether it is the value of one row, the first or the last: the order of the rows tells which.</summary>
    public bool Picks => Kind.IsFirst || Kind.IsLast || Kind.IsFirstNonNull || Kind.IsLastNonNull;

    /// <summary>Whether it is a variance or its root: null over few values too, not over none alone.</summary>
    public bool Spreads => Kind.IsStd || Kind.IsVar;

    /// <summary>Whether it is picked from all the values of a group in their order (a median, a quantile): they are kept until the group has all its rows.</summary>
    public bool Collects => Kind.IsMedian || Kind.IsQuantile;

    /// <summary>Whether it is the values of a group as a list, in the order of the rows, nulls among them: kept as those are, with the place of each.</summary>
    public bool Lists => Kind.IsList;
}

/// <summary>
/// The rows in groups of equal keys (without keys: one group, also of no rows) and aggregates of each: the columns of the
/// next stage are the keys, then the aggregates. The groups come in order of first appearance where <paramref name="inOrder"/>
/// asks for it, else in any.
/// </summary>
internal sealed class AggregateSink(GroupKey[] keys, Aggregate[] aggregates, bool inOrder, IReadOnlySet<int>? read = null) : StageSink
{
    public GroupKey[] Keys => keys;

    public Aggregate[] Aggregates => aggregates;

    /// <summary>Whether it is of groups made from others, of more keys.</summary>
    private bool IsLevel { get; init; }

    /// <summary>Whether anyone reads an aggregate.</summary>
    public bool Reads(int aggregate) => read?.Contains(keys.Length + aggregate) != false;

    /// <summary>Whether the groups must come in order of first appearance.</summary>
    public bool InOrder => inOrder && (keys.Length > 0 || IsLevel);

    /// <summary>Whether the places of the rows are needed: for that, or to find a first or a last one.</summary>
    public bool ReadsOrder => InOrder || aggregates.Where((a, i) => (a.Picks || a.Lists) && Reads(i)).Any();

    public override int[] Inputs => _inputs ??=
        [.. keys.Select(static k => k.Register).Concat(aggregates.Where((a, i) => a.Input >= 0 && Reads(i)).SelectMany(static a => (int[])[a.Input, .. a.Keep >= 0 ? [a.Keep] : (ReadOnlySpan<int>)[], .. a.Steps.SelectMany(static s => s.Columns).Select(static k => k.Register)])).Distinct()];

    private int[]? _inputs;

    public override StageSink Pruned(IReadOnlySet<int> read) => new AggregateSink(keys, aggregates, inOrder, read);

    /// <summary>The same for groups made from this one's by some of its keys: a state of either is one of the other's.</summary>
    public AggregateSink OfLevel(int[] of) => new([.. of.Select(k => keys[k])], aggregates, inOrder,
        read is null ? null : read.Where(c => c >= keys.Length).Select(c => c - keys.Length + of.Length).ToHashSet()) { IsLevel = true, _inputs = Inputs };

    public override IGathering Start() => new AggregateTable(this);

    public override bool Merges => true;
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
    private readonly NativeArray<long> _rows = new();
    private readonly NativeArray<long>?[] _nulls; // by input; null: it has none so far
    private readonly WideSums _wide = new();
    private readonly Sums<long> _longs = new();
    private readonly Sums<double> _doubles = new();
    private readonly Deviations _deviations = new();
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
    private int _count; // the groups whose states are there

    public AggregateTable(AggregateSink sink) : this(sink, sink.Keys.Length > 0 ? new(sink.Keys.Length) : null)
    {
    }

    private AggregateTable(AggregateSink sink, KeyGroups? groups)
    {
        _sink = sink;
        _keyInputs = [.. sink.Keys.Select(k => sink.Inputs.IndexOf(k.Register))];
        _keyTypes = [.. sink.Keys.Select(static k => k.Type)];
        _inputs = [.. sink.Aggregates.Select((a, i) => a.Input >= 0 && sink.Reads(i) ? sink.Inputs.IndexOf(a.Input) : -1)];
        _nulls = new NativeArray<long>?[sink.Inputs.Length];
        _countsNulls = [.. sink.Inputs.Select((_, input) => sink.Aggregates.Where((a, i) => _inputs[i] == input && !a.Picks && !a.Distinct && !a.Spreads && !a.Lists).Any())];
        if (sink.InOrder) _ = PickedBy(false, -1, -1, []);
        _states = [.. sink.Aggregates.Select((a, i) => _inputs[i] < 0 ? -1 : StateOf(a, _inputs[i], a.Keep < 0 ? -1 : sink.Inputs.IndexOf(a.Keep), [.. a.Steps.Select(s => s.Over(r => sink.Inputs.IndexOf(r)))]))];
        _groups = groups;
        if (_groups is null) Grow(1);
    }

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
            Collected? values = _collected.Find(c => c.Input == input && c is Listed == aggregate.Lists && (c is not Listed listed || listed.Keep == keep && RowStep.AreSame(listed.Steps, steps)));
            if (values is null)
            {
                _collected.Add(values = aggregate.Lists ? new Listed(input, keep, steps, ((ListType)aggregate.Type).ValueDataType, _sink.Keys.Length > 0, aggregate.Shown)
                    : ValueTypes.Visit<CollectedOf, Collected>(aggregate.InputType, new(input, _sink.Keys.Length > 0, aggregate.Shown)));
            }
            _quantiles.Add((values, values.Of(kind)));
            return _quantiles.Count - 1;
        }
        if (aggregate.Spreads) return _deviations.Of(input, ValueTypes.Visit<Converter<double>, Loader<double>>(aggregate.InputType, default));
        if (kind.IsMean) return _doubles.Of(input, ValueTypes.Visit<Converter<double>, Loader<double>>(aggregate.InputType, default));
        if (kind.IsSum || kind.IsSumOrNull)
        {
            return aggregate.InputType switch
            {
                Decimal128Type => _wide.Of(input, aggregate.Digits),
                HalfFloatType or FloatType or DoubleType => _doubles.Of(input, ValueTypes.Visit<Converter<double>, Loader<double>>(aggregate.InputType, default)),
                BooleanType => _longs.Of(input, new BooleanLoader()),
                _ => _longs.Of(input, ValueTypes.Visit<Converter<long>, Loader<long>>(aggregate.InputType, default)),
            };
        }
        if (kind.IsCount || kind.IsLen) return -1;
        StorageType storage = ValueTypes.IsBytes(aggregate.InputType) ? StorageType.Views : StorageTypes.Of(aggregate.InputType);
        if (aggregate.Picks)
        {
            PickedBy(kind.IsLast || kind.IsLastNonNull, kind.IsFirstNonNull || kind.IsLastNonNull ? input : -1, keep, steps is [{ Kind: RowStepKind.Sort, Columns: var by }] ? by : []).Values.Add((input, _values.Count));
            _values.Add(ValueSlots.Create(storage));
            return _values.Count - 1;
        }
        int known = _extremes.FindIndex(e => e.Input == input && e.Kind.Equals(kind));
        if (known >= 0) return known;
        _extremes.Add(storage == StorageType.Views ? new TextExtremes(kind, input)
            : storage == StorageType.Bit ? new BitExtremes(kind, input)
            : ValueTypes.Visit<ExtremesOf, Extremes>(aggregate.InputType, new(kind, input)));
        return _extremes.Count - 1;
    }

    // The aggregates that go by the first or the last row, or by that of those with a value of an input: all by the same rows.
    private Picked PickedBy(bool last, int nonNull, int keep, ListKey[] by)
    {
        if (_picked.Find(p => p.Last == last && p.NonNull == nonNull && p.Keep == keep && p.By.Length == by.Length && !p.By.Where((k, i) => k.Register != by[i].Register || k.Order != by[i].Order).Any()) is { } known) return known;
        Picked picked = new(last, nonNull, keep, by);
        // The keys of the row a group goes by are kept as its values are, and written with them.
        for (int k = 0; k < by.Length; k++)
        {
            picked.KeySlots[k] = _values.Count;
            picked.Values.Add((by[k].Register, _values.Count));
            _values.Add(ValueSlots.Create(ValueTypes.IsBytes(by[k].Type) ? StorageType.Views : StorageTypes.Of(by[k].Type)));
        }
        _picked.Add(picked);
        return picked;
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
        if (_count > 0 || groups <= 0 || (long)groups * Math.Max(1, _sink.Aggregates.Length) > System.Array.MaxLength) return;
        _groups?.Reserve(groups);
        _rows.Reserve(groups);
        _wide.Reserve(groups);
        _longs.Reserve(groups);
        _doubles.Reserve(groups);
        _deviations.Reserve(groups);
        foreach (Extremes extremes in _extremes)
        {
            if (extremes is not TextExtremes) extremes.Reserve(groups, 0);
        }
        foreach (Picked picked in _picked) picked.Places.Reserve(groups);
    }

    // The rows of a block into the states of their groups: of `groups`, or all of `only`.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Add(ReadOnlySpan<ColumnBlock> columns, int length, int* groups, int only, int known, Int128* places, BlockScratch scratch)
    {
        if (groups == null) _rows.At(only) += length;
        else AggregateKernels.Count(groups, length, Pointer(_rows));
        for (int i = 0; i < _nulls.Length; i++) CountNulls(i, columns[i], groups, only, scratch);
        _wide.Add(columns, groups, only, length, scratch);
        _longs.Add(columns, groups, only, length, scratch);
        _doubles.Add(columns, groups, only, length, scratch);
        _deviations.Add(columns, groups, only, length, scratch);
        foreach (Extremes extremes in _extremes) extremes.Add(columns[extremes.Input], groups, only, length, scratch);
        foreach (Distincts distincts in _distincts) distincts.Add(columns[distincts.Input], distincts.Keep < 0 ? null : columns[distincts.Keep], groups, only, length, scratch);
        foreach (Collected collected in _collected)
        {
            if (collected is Listed listed) listed.Add(columns, groups, only, length, _row, places, scratch);
            else collected.Add(columns[collected.Input], groups, only, length, _row, places, scratch);
        }
        foreach (Picked picked in _picked) Pick(picked, columns, groups, only, length, known, places, scratch);
        _row += length;
    }

    // The rows of a block that groups go by from now on, and their values.
    private void Pick(Picked picked, ReadOnlySpan<ColumnBlock> columns, int* groups, int only, int length, int known, Int128* places, BlockScratch scratch)
    {
        ulong* valid = null;
        if (picked.NonNull >= 0)
        {
            ulong* loaded = scratch.RentPointer<ulong>(Masks.Words(length));
            if (!columns[picked.NonNull].LoadValid(new(loaded, Masks.Words(length)))) valid = loaded;
        }
        // The rows a condition is true for alone count (not by nulls: a value of theirs may be a null of its own).
        if (picked.Keep >= 0)
        {
            Span<ulong> kept = scratch.RentMask(length);
            True(columns[picked.Keep], kept, scratch);
            if (valid != null) Masks.And(kept, new ReadOnlySpan<ulong>(valid, kept.Length));
            fixed (ulong* bits = kept) valid = bits; // scratch: native memory, whose address holds
        }
        int* rows = scratch.RentPointer<int>(length), slots = scratch.RentPointer<int>(length);
        if (places != null && groups == null && picked.By.Length == 0)
        {
            groups = scratch.RentPointer<int>(length);
            new Span<int>(groups, length).Fill(only);
        }
        int taken = picked.By.Length > 0 ? Choose(picked, columns, groups, only, length, valid, places, rows, slots, scratch)
            : places != null ? picked.Places.Take(groups, length, valid, places, rows, slots) : picked.Places.Take(groups, only, length, valid, _row, known, _late, rows, slots);
        foreach (var (input, values) in picked.Values) _values[values].Set(columns[input], rows, slots, taken, scratch);
    }

    /// <summary>
    /// The rows of a block that groups go by from now on where the rows are in the order of keys: of each group the best row of the
    /// block first (rows against rows), then that one against the row the group went by so far, whose keys are kept. Writes the
    /// rows and their groups, each group once; how many.
    /// </summary>
    private int Choose(Picked picked, ReadOnlySpan<ColumnBlock> columns, int* groups, int only, int length, ulong* valid, Int128* places, int* rows, int* slots, BlockScratch scratch)
    {
        ListKey[] by = picked.By;
        Span<ColumnBlock> keys = scratch.Rent<ColumnBlock>(by.Length), held = scratch.Rent<ColumnBlock>(by.Length);
        for (int k = 0; k < by.Length; k++)
        {
            ColumnBlock block = columns[by[k].Register];
            keys[k] = block.Storage == StorageType.Null ? block : BlockKernels.Flatten(block, block.Storage, scratch);
            held[k] = _values[picked.KeySlots[k]].Read(0, _count, scratch);
        }
        int* candidates = picked.Candidates.Pointer;
        Int128* chosen = picked.Places.Pointer;
        Int128 none = picked.Places.None;
        bool last = picked.Last;
        int touched = 0;
        for (int i = 0; i < length; i++)
        {
            if (valid != null && (valid[i >> 6] >> (i & 63) & 1) == 0) continue;
            int group = groups == null ? only : groups[i], candidate = candidates[group];
            if (candidate < 0)
            {
                candidates[group] = i;
                slots[touched++] = group;
            }
            else if (IsBefore(Order(by, keys, i, keys, candidate), places != null ? places[i] : _row + i, places != null ? places[candidate] : _row + candidate, last)) candidates[group] = i;
        }
        int taken = 0;
        for (int t = 0; t < touched; t++)
        {
            int group = slots[t], row = candidates[group];
            candidates[group] = -1;
            Int128 place = places != null ? places[row] : _row + row;
            if (chosen[group] != none && !IsBefore(Order(by, keys, row, held, group), place, chosen[group], last)) continue;
            chosen[group] = place;
            (rows[taken], slots[taken]) = (row, group);
            taken++;
        }
        return taken;
    }

    /// <summary>The same of the groups of another table from <paramref name="first"/> on, which are <paramref name="groups"/> here (several may be one here): those whose row is now that one's, by their numbers there and here.</summary>
    private int Choose(Picked picked, AggregateTable other, Picked theirs, ReadOnlySpan<int> groups, int first, int* from, int* slots)
    {
        ListKey[] by = picked.By;
        using BlockScratch scratch = new();
        Span<ColumnBlock> keys = scratch.Rent<ColumnBlock>(by.Length), held = scratch.Rent<ColumnBlock>(by.Length);
        for (int k = 0; k < by.Length; k++)
        {
            keys[k] = other._values[theirs.KeySlots[k]].Read(0, other._count, scratch);
            held[k] = _values[picked.KeySlots[k]].Read(0, _count, scratch);
        }
        int* candidates = picked.Candidates.Pointer;
        Int128* chosen = picked.Places.Pointer, others = theirs.Places.Pointer;
        Int128 none = picked.Places.None;
        bool last = picked.Last;
        int touched = 0;
        for (int g = 0; g < groups.Length; g++)
        {
            if (others[first + g] == none) continue;
            int group = groups[g], candidate = candidates[group];
            if (candidate < 0)
            {
                candidates[group] = first + g;
                slots[touched++] = group;
            }
            else if (IsBefore(Order(by, keys, first + g, keys, candidate), others[first + g], others[candidate], last)) candidates[group] = first + g;
        }
        int taken = 0;
        for (int t = 0; t < touched; t++)
        {
            int group = slots[t], theirGroup = candidates[group];
            candidates[group] = -1;
            if (chosen[group] != none && !IsBefore(Order(by, keys, theirGroup, held, group), others[theirGroup], chosen[group], last)) continue;
            chosen[group] = others[theirGroup];
            (from[taken], slots[taken]) = (theirGroup, group);
            taken++;
        }
        return taken;
    }

    // Whether a row is the one to go by rather than another: before it in the order of the keys (behind it, for the last one), and of
    // rows equal in all keys the one at the earlier place (the later one).
    private static bool IsBefore(int order, Int128 place, Int128 other, bool last) => last ? order > 0 || order == 0 && place > other : order < 0 || order == 0 && place < other;

    /// <summary>
    /// Row <paramref name="i"/> of key columns against row <paramref name="j"/> of others (flat blocks), as a sort puts rows
    /// (<see cref="RowSort"/>): key after key, a null where the key says (first or last, whatever its direction), values by the rule of
    /// values (a NaN the greatest, -0.0 as 0.0, texts by their bytes), the other way around for a key that descends.
    /// </summary>
    private static int Order(ListKey[] by, ReadOnlySpan<ColumnBlock> some, int i, ReadOnlySpan<ColumnBlock> others, int j)
    {
        for (int k = 0; k < by.Length; k++)
        {
            bool has = Has(some[k], i), hasOther = Has(others[k], j);
            if (!has || !hasOther)
            {
                if (has == hasOther) continue;
                return has == by[k].Order.NullsFirst ? 1 : -1;
            }
            int order = ListBlocks.Compare(some[k], i, others[k], j);
            if (order != 0) return by[k].Order.Descending ? -order : order;
        }
        return 0;

        static bool Has(in ColumnBlock block, int at) => block.Storage != StorageType.Null && (block.Valid == null || (block.Valid[at >> 6] >> (at & 63) & 1) != 0);
    }

    public void Merge(IPartialGathering other)
    {
        AggregateTable from = (AggregateTable)other;
        Merge(from, 0, from._count);
        from.Clear();
    }

    /// <summary>How many groups there are.</summary>
    public int Groups => _count;

    /// <summary>Takes in the groups of <paramref name="other"/>, which stays as it is; <paramref name="groups"/> says which one here each of them is.</summary>
    public void Merge(AggregateTable other, Span<int> groups) => Merge(other, 0, groups);

    // Takes in the groups of another table from `first` to before `end`.
    private void Merge(AggregateTable other, int first, int end)
    {
        if (first == end) return;
        // The group here of each group there.
        using NativeArray<int> map = new(end - first);
        Merge(other, first, map.AsSpan(0, end - first));
    }

    private void Merge(AggregateTable other, int first, Span<int> groups)
    {
        if (groups.IsEmpty) return;
        if (_groups is null) groups[0] = 0;
        else
        {
            _groups.Merge(other._groups!, first, groups);
            Grow(_groups.Count);
        }
        MergeStates(other, first, groups);
    }

    // The states of the groups there from `first` on into those of `groups` here.
    private void MergeStates(AggregateTable other, int first, ReadOnlySpan<int> groups)
    {
        Add(_rows, other._rows, groups, first);
        for (int i = 0; i < _nulls.Length; i++)
        {
            if (other._nulls[i] is { } nulls) Add(NullsOf(i), nulls, groups, first);
        }
        _wide.Merge(other._wide, groups, first);
        _longs.Merge(other._longs, groups, first);
        _doubles.Merge(other._doubles, groups, first);
        _deviations.Merge(other._deviations, groups, first);
        for (int i = 0; i < _extremes.Count; i++) _extremes[i].Merge(other._extremes[i], groups, first);
        for (int i = 0; i < _distincts.Count; i++) _distincts[i].Merge(other._distincts[i], groups, first);
        for (int i = 0; i < _collected.Count; i++) _collected[i].Merge(other._collected[i], groups, first);
        if (_picked.Count > 0)
        {
            using NativeArray<int> room = new(2 * groups.Length);
            int* from = room.Pointer, slots = from + groups.Length;
            for (int p = 0; p < _picked.Count; p++)
            {
                int taken = _picked[p].By.Length > 0 ? Choose(_picked[p], other, other._picked[p], groups, first, from, slots) : _picked[p].Places.Merge(other._picked[p].Places, groups, first, from, slots);
                foreach (var (_, values) in _picked[p].Values) _values[values].Set(other._values[values], from, slots, taken);
            }
        }
        _newest = Math.Max(_newest, other._newest);

        static void Add(NativeArray<long> counts, NativeArray<long> others, ReadOnlySpan<int> groups, int first)
        {
            for (int g = 0; g < groups.Length; g++) counts.At(groups[g]) += others.At(first + g);
        }
    }

    /// <summary>Whether some of its groups may be merged without the others.</summary>
    public bool Splits => _distincts.All(static d => d.IsSealed) && _collected.All(static c => c.IsSealed);

    /// <summary>
    /// Takes in <paramref name="count"/> groups of <paramref name="finer"/> from <paramref name="first"/> on, a table of the same aggregates
    /// by more keys: those with equal <paramref name="columns"/> of its keys, which are the keys here, are one group.
    /// </summary>
    public void MergeFiner(AggregateTable finer, int[] columns, int first, int count)
    {
        if (count == 0) return;
        using NativeArray<int> map = new(count);
        Span<int> groups = map.AsSpan(0, count);
        if (_groups is null) groups.Clear();
        else
        {
            using BlockScratch scratch = new();
            for (int start = 0; start < count; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, count - start);
                Span<ColumnBlock> keys = scratch.Rent<ColumnBlock>(columns.Length);
                for (int k = 0; k < keys.Length; k++) keys[k] = finer._groups!.Keys(columns[k], first + start, length, _sink.Keys[k].Storage, scratch);
                _groups.Assign(keys, _keyTypes, groups.Slice(start, length), scratch);
            }
            Grow(_groups.Count);
        }
        MergeStates(finer, first, groups);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Many groups: small tables, each put in order of partitions once it is full, then merged a partition at a time

    public bool Partitions => _groups is not null;

    public void Partition()
    {
        using NativeArray<int> order = new(Math.Max(1, _count));
        Span<int> groups = order.AsSpan(0, _count);
        _starts = new int[KeyGroups.Partitions + 1];
        _groups!.Partition(groups, _starts);
        foreach (Distincts distincts in _distincts) distincts.Seal(groups);
        foreach (Collected collected in _collected) collected.Seal(groups);
        Renumber(groups, places: true, threads: 1);
    }

    /// <summary>The groups a table takes in at a time where that can be chosen: what stays in a thread's cache.</summary>
    public const int GroupsAtOnce = 16384;

    /// <summary>What comes after this table, full: another one, or where grouping hardly makes fewer of the rows, those as they are (<see cref="PartitionedRows"/>).</summary>
    public IPartialGathering Next() => Shrinks ? new AggregateTable(_sink) : new PartitionedRows(_sink);

    public bool Shrinks
    {
        get
        {
            long rows = 0;
            foreach (long group in _rows.AsSpan(0, _count)) rows += group;
            return rows >= 2L * _count;
        }
    }

    public IGathering? Combine(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop)
    {
        if (Merged(_sink, parts, threads, stop, partitioned: false) is not { } tables) return null;
        try
        {
            return tables.Length == 0 ? new AggregateTable(_sink) : Concatenated(_sink, tables, threads);
        }
        finally
        {
            foreach (AggregateTable table in tables) table.Dispose();
        }
    }

    public IReadOnlyList<IPartialGathering>? Condense(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop) => Merged(_sink, parts, threads, stop, partitioned: true);

    /// <summary>A table for each range of partitions, with what the parts, partitioned all, have of it; those without groups are left out. The parts are disposed then. Null once <paramref name="stop"/> is set.</summary>
    public static AggregateTable[]? Merged(AggregateSink sink, IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop, bool partitioned)
    {
        long held = parts.Sum(static p => (long)p.Rows);
        // Neighbouring partitions together: enough of them for every thread, none larger than need be.
        int ranges = (int)Math.Clamp(held / GroupsAtOnce, Math.Min(4 * threads, KeyGroups.Partitions), KeyGroups.Partitions);
        var merged = new AggregateTable?[ranges];
        bool done = false;
        try
        {
            WorkGroup.For(0, ranges, threads, r =>
            {
                int low = (int)((long)r * KeyGroups.Partitions / ranges), high = (int)((r + 1L) * KeyGroups.Partitions / ranges);
                AggregateTable table = merged[r] = new(sink);
                foreach (IPartialGathering part in parts)
                {
                    if (stop.IsSet) return;
                    if (part is PartitionedRows rows) rows.AppendTo(table, low, high);
                    else if (part is AggregateTable groups) table.Merge(groups, groups._starts![low], groups._starts[high]);
                }
                if (partitioned) table.Partition();
            });
            if (stop.IsSet) return null;
            done = true;
        }
        finally
        {
            foreach (AggregateTable? table in merged)
            {
                if (!done || table!._count == 0) table?.Dispose();
            }
        }
        foreach (IPartialGathering part in parts) part.Dispose();
        return [.. merged.OfType<AggregateTable>().Where(static t => t._count > 0)];
    }

    /// <summary>The groups of tables without a key in common, one behind another. No more rows are added to it.</summary>
    public static AggregateTable Concatenated(AggregateSink sink, AggregateTable[] parts, int threads)
    {
        long count = parts.Sum(static p => (long)p._count);
        Check(sink, count);
        AggregateTable all = new(sink, KeyGroups.Concatenate([.. parts.Select(static p => p._groups!)], threads));
        try
        {
            all.Reserve(parts, (int)count);
            int[] starts = new int[parts.Length];
            for (int p = 1; p < parts.Length; p++) starts[p] = starts[p - 1] + parts[p - 1]._count;
            WorkGroup.For(0, parts.Length, threads, p => all.Put(parts[p], p, starts[p]));
            return all;
        }
        catch
        {
            all.Dispose();
            throw;
        }
    }

    // Room for the states of the parts, none of them written.
    private void Reserve(AggregateTable[] parts, int count)
    {
        _count = count;
        _rows.Reserve(count);
        for (int i = 0; i < _nulls.Length; i++)
        {
            if (parts.Any(p => p._nulls[i] is not null)) (_nulls[i] = new())!.Reserve(count);
        }
        _wide.Reserve(count, [.. parts.Select(static p => p._wide)]);
        _longs.Reserve(count);
        _doubles.Reserve(count);
        _deviations.Reserve(count);
        foreach (Extremes extremes in _extremes) extremes.Reserve(count, parts.Length);
        foreach (Distincts distincts in _distincts) distincts.Reserve(count);
        foreach (Collected collected in _collected) collected.Reserve(count);
        if (_sink.InOrder) _picked[0].Places.Reserve(count);
        foreach (ValueSlots values in _values) values.Reserve(count, parts.Length);
    }

    // The states of a part, by its number, as those of the groups from `at` on; side by side with others. Of the places only those the groups
    // are put in order by are needed still.
    private void Put(AggregateTable part, int number, int at)
    {
        int count = part._count;
        part._rows.AsSpan(0, count).CopyTo(_rows.AsSpan(at));
        for (int i = 0; i < _nulls.Length; i++)
        {
            if (_nulls[i] is not { } nulls) continue;
            if (part._nulls[i] is { } own) own.AsSpan(0, count).CopyTo(nulls.AsSpan(at));
            else nulls.AsSpan(at, count).Clear();
        }
        _wide.Put(part._wide, count, at);
        _longs.Put(part._longs, count, at);
        _doubles.Put(part._doubles, count, at);
        _deviations.Put(part._deviations, count, at);
        for (int i = 0; i < _extremes.Count; i++) _extremes[i].Put(part._extremes[i], number, count, at);
        for (int i = 0; i < _distincts.Count; i++) _distincts[i].Put(part._distincts[i], count, at);
        for (int i = 0; i < _collected.Count; i++) _collected[i].Put(part._collected[i], count, at);
        if (_sink.InOrder) _picked[0].Places.Put(part._picked[0].Places, count, at);
        for (int i = 0; i < _values.Count; i++) _values[i].Put(part._values[i], number, count, at);
    }

    // The groups in another order. No more rows are added; with `places`, they are merged into others.
    private void Renumber(ReadOnlySpan<int> order, bool places, int threads)
    {
        // Side by side: each looks through all of its memory.
        List<Action<ReadOnlySpan<int>>> states = [_groups!.Seal, By(_rows), _wide.Reorder, _longs.Reorder, _doubles.Reorder, _deviations.Reorder];
        states.AddRange(_nulls.OfType<NativeArray<long>>().Select(By));
        states.AddRange(_extremes.Select(static e => (Action<ReadOnlySpan<int>>)e.Reorder));
        states.AddRange(_distincts.Select(static d => (Action<ReadOnlySpan<int>>)d.Reorder));
        states.AddRange(_collected.Select(static c => (Action<ReadOnlySpan<int>>)c.Reorder));
        states.AddRange(_values.Select(static v => (Action<ReadOnlySpan<int>>)v.Reorder));
        if (places) states.AddRange(_picked.Select(static p => (Action<ReadOnlySpan<int>>)p.Places.Reorder));
        int length = order.Length;
        fixed (int* groups = order)
        {
            int* all = groups;
            WorkGroup.For(0, states.Count, length < GroupsAtOnce ? 1 : threads, i => states[i](new(all, length)));
        }

        static Action<ReadOnlySpan<int>> By(NativeArray<long> counts) => order => counts.Reorder(order);
    }

    // No rows yet, the memory kept.
    private void Clear()
    {
        _groups?.Clear();
        _wide.Clear();
        foreach (Distincts distincts in _distincts) distincts.Clear();
        foreach (Collected collected in _collected) collected.Clear();
        foreach (Extremes extremes in _extremes) extremes.Clear();
        foreach (ValueSlots values in _values) values.Clear();
        (_count, _newest) = (0, -1);
        if (_groups is null) Grow(1);
    }

    // The nulls of an input by group, counted from now on.
    private NativeArray<long> NullsOf(int input)
    {
        if (_nulls[input] is { } counts) return counts;
        _nulls[input] = counts = new();
        Extend(counts, 0, _count, 0);
        return counts;
    }

    private void CountNulls(int input, in ColumnBlock block, int* groups, int only, BlockScratch scratch)
    {
        if (block.AllValid && block.Encoding != BlockEncoding.Dictionary || !_countsNulls[input]) return;
        AggregateKernels.CountNulls(block, groups, Pointer(NullsOf(input)) + only, scratch);
    }

    private void Grow(int count)
    {
        if (count == _count) return;
        Check(_sink, count);
        Extend(_rows, _count, count, 0);
        foreach (NativeArray<long>? nulls in _nulls)
        {
            if (nulls is not null) Extend(nulls, _count, count, 0);
        }
        _wide.Grow(_count, count);
        _longs.Grow(_count, count);
        _doubles.Grow(_count, count);
        _deviations.Grow(_count, count);
        foreach (Extremes extremes in _extremes) extremes.Grow(_count, count);
        foreach (Distincts distincts in _distincts) distincts.Grow(_count, count);
        foreach (Picked picked in _picked) picked.Grow(_count, count);
        foreach (ValueSlots values in _values) values.Grow(_count, count);
        _count = count;
    }

    private static void Check(AggregateSink sink, long groups)
    {
        if (groups * Math.Max(1, sink.Aggregates.Length) > System.Array.MaxLength) throw new NotSupportedException($"{groups} groups of {sink.Aggregates.Length} aggregates are more than a query holds.");
    }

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
        // The medians and quantiles are picked first: it is they that are put in order then, not the values they come from.
        foreach (Collected collected in _collected) collected.Pick(_count);
        // Those of one thread, or of few rows, are in order already.
        if (_sink.InOrder && !_picked[0].Places.InOrder(_count))
        {
            // The states are put in order, not what is made of them: that is worked out for the groups someone reads.
            using NativeArray<int> order = new(Math.Max(1, _count));
            Span<int> groups = order.AsSpan(0, _count);
            _picked[0].Places.Sort(groups, threads);
            foreach (Picked picked in _picked) picked.Dispose();
            Renumber(groups, places: false, threads);
        }
        foreach (Picked picked in _picked) picked.Dispose();
        foreach (Distincts distincts in _distincts) distincts.Settle();
        foreach (Collected collected in _collected) collected.Settle();
    }

    private const int Step = 2048;

    int IPartialGathering.Rows => Math.Max(Math.Max(_count, _distincts.Count == 0 ? 0 : _distincts.Max(static d => d.Pairs)), _collected.Count == 0 ? 0 : _collected.Max(static c => c.Count));

    public long Held => Math.Max(((IPartialGathering)this).Rows,
        ((_groups?.TextBytes ?? 0) + _values.Sum(static v => (long)v.BytesUsed) + _extremes.Sum(static e => e.BytesUsed) + _distincts.Sum(static d => d.BytesUsed) + _collected.Sum(static c => c.BytesUsed)) / IPartialGathering.BytesOfARow);

    int IRowBlocks.Rows => _count;

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
    {
        if (column < _sink.Keys.Length) return _groups!.Keys(column, start, length, _sink.Keys[column].Storage, scratch);
        int number = column - _sink.Keys.Length;
        Aggregate aggregate = _sink.Aggregates[number];
        AggKind kind = aggregate.Kind;
        ReadOnlySpan<long> rows = _rows.AsSpan(start, length), nulls = _inputs[number] >= 0 && _nulls[_inputs[number]] is { } counts ? counts.AsSpan(start, length) : default;
        if (kind.IsLen || kind.IsCount)
        {
            uint* result = scratch.RentPointer<uint>(length);
            ReadOnlySpan<long> distinct = aggregate.Distinct ? _distincts[_states[number]].Counts(start, length) : default;
            for (int i = 0; i < length; i++)
            {
                long values = aggregate.Distinct ? distinct[i] : rows[i] - (nulls.IsEmpty ? 0 : nulls[i]);
                result[i] = values <= uint.MaxValue ? (uint)values : throw new OverflowException($"A count of {values} rows is outside the range of UInt32: {ExactExpressions.Text(aggregate.Shown)}");
            }
            return ColumnBlock.Flat(StorageType.UInt32, result, null, length);
        }
        if (aggregate.Picks) return _values[_states[number]].Read(start, length, scratch);
        if (aggregate.Spreads) return _deviations.Read(_states[number], start, length, kind, scratch);
        ColumnBlock block = aggregate.Collects || aggregate.Lists ? _quantiles[_states[number]].Values.Read(_quantiles[_states[number]].Pick, start, length, scratch)
            : kind.IsMean ? Means(_states[number], start, rows, nulls, scratch)
            : !kind.IsSum && !kind.IsSumOrNull ? _extremes[_states[number]].Read(start, length, scratch)
            : aggregate.InputType switch
            {
                Decimal128Type => _wide.Read(_states[number], start, length, aggregate.Shown, scratch),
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
        foreach (NativeArray<long>? nulls in _nulls) nulls?.Dispose();
        _wide.Dispose();
        _longs.Dispose();
        _doubles.Dispose();
        _deviations.Dispose();
        foreach (Extremes extremes in _extremes) extremes.Dispose();
        foreach (Distincts distincts in _distincts) distincts.Dispose();
        foreach (Collected collected in _collected) collected.Dispose();
        foreach (Picked picked in _picked) picked.Dispose();
        foreach (ValueSlots values in _values) values.Dispose();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // States

    /// <summary>The values of a block as numbers to add, null rows as 0.</summary>
    private abstract class Loader<T> where T : unmanaged
    {
        public abstract T* Load(in ColumnBlock block, BlockScratch scratch);
    }

    private sealed class NumberLoader<TFrom, T> : Loader<T> where TFrom : unmanaged, INumber<TFrom> where T : unmanaged, INumber<T>
    {
        public override T* Load(in ColumnBlock block, BlockScratch scratch) => AggregateKernels.Values<TFrom, T>(block, T.Zero, scratch);
    }

    private sealed class BooleanLoader : Loader<long>
    {
        public override long* Load(in ColumnBlock block, BlockScratch scratch) => AggregateKernels.Booleans(block, scratch);
    }

    private readonly struct Converter<T> : INumericVisitor<Loader<T>> where T : unmanaged, INumber<T>
    {
        public Loader<T> Visit<TFrom>(bool floating) where TFrom : unmanaged, INumber<TFrom> => new NumberLoader<TFrom, T>();
    }

    /// <summary>Sums of one kind of number, those of a group side by side.</summary>
    private class Sums<T> : IDisposable where T : unmanaged, INumber<T>
    {
        private readonly List<(int Input, Loader<T> Loader)> _columns = [];
        protected NativeArray<T> States { get; } = new();

        /// <summary>The sums of a group.</summary>
        protected int Stride => _columns.Count;

        /// <summary>The number of the sum of an input, a new one when it is not summed yet.</summary>
        public int Of(int input, Loader<T> loader)
        {
            int known = _columns.FindIndex(c => c.Input == input);
            if (known >= 0) return known;
            _columns.Add((input, loader));
            return _columns.Count - 1;
        }

        public virtual void Grow(int from, int to) => Extend(States, from * Stride, to * Stride, T.Zero);

        public void Add(ReadOnlySpan<ColumnBlock> blocks, int* groups, int only, int rows, BlockScratch scratch)
        {
            if (Stride == 0) return;
            T** values = (T**)scratch.RentPointer<nint>(Stride);
            int* bounds = scratch.RentPointer<int>(Stride);
            for (int c = 0; c < Stride; c++)
            {
                ref readonly ColumnBlock block = ref blocks[_columns[c].Input];
                values[c] = _columns[c].Loader.Load(block, scratch);
                bounds[c] = block.Bound;
            }
            Add(values, bounds, groups, only, rows);
        }

        protected virtual void Add(T** values, int* bounds, int* groups, int only, int rows)
        {
            T* states = Pointer(States);
            if (groups != null) AggregateKernels.Add(values, Stride, groups, rows, states);
            else for (int c = 0; c < Stride; c++) states[(long)only * Stride + c] += AggregateKernels.Sum(values[c], rows, bounds[c]);
        }

        /// <summary>Adds the sums of <paramref name="other"/>: those of its group <c>g</c> to those of <c>groups[g]</c>.</summary>
        public void Merge(Sums<T> other, ReadOnlySpan<int> groups, int first)
        {
            if (Stride == 0) return;
            T* states = Pointer(States), others = Pointer(other.States) + (long)first * Stride;
            for (int g = 0; g < groups.Length; g++)
            {
                T* state = states + (long)groups[g] * Stride;
                for (int c = 0; c < Stride; c++) state[c] += *others++;
            }
        }

        public ColumnBlock Read<TTo>(int state, int start, int length, BlockScratch scratch) where TTo : unmanaged, INumber<TTo>
        {
            TTo* result = scratch.RentPointer<TTo>(length);
            T* states = Pointer(States) + (long)start * Stride + state;
            for (int i = 0; i < length; i++) result[i] = TTo.CreateTruncating(states[(long)i * Stride]);
            return ColumnBlock.Flat(StorageTypes.Of<TTo>(), result, null, length);
        }

        public virtual void Reorder(ReadOnlySpan<int> order) => States.Reorder(order, Stride);

        /// <summary>Room for the sums of <paramref name="count"/> groups, not written.</summary>
        public void Reserve(int count) => States.Reserve(count * Stride);

        /// <summary>The sums of the first <paramref name="count"/> groups of <paramref name="part"/> as those of the groups from <paramref name="at"/> on.</summary>
        public virtual void Put(Sums<T> part, int count, int at) => part.States.AsSpan(0, count * Stride).CopyTo(States.AsSpan(at * Stride));

        public virtual void Dispose() => States.Dispose();
    }

    /// <summary>What variances are made of, those of a group side by side: one for each input, whatever is asked of it.</summary>
    private sealed class Deviations : IDisposable
    {
        private readonly List<(int Input, Loader<double> Loader)> _columns = [];
        private readonly NativeArray<Deviation> _states = new();

        private int Stride => _columns.Count;

        public int Of(int input, Loader<double> loader)
        {
            int known = _columns.FindIndex(c => c.Input == input);
            if (known >= 0) return known;
            _columns.Add((input, loader));
            return _columns.Count - 1;
        }

        public void Grow(int from, int to) => Extend(_states, from * Stride, to * Stride, default);

        public void Add(ReadOnlySpan<ColumnBlock> blocks, int* groups, int only, int rows, BlockScratch scratch)
        {
            for (int c = 0; c < Stride; c++)
            {
                ref readonly ColumnBlock block = ref blocks[_columns[c].Input];
                ulong* valid = scratch.RentPointer<ulong>(Masks.Words(rows));
                if (block.LoadValid(new(valid, Masks.Words(rows)))) valid = null;
                AggregateKernels.Deviate(_columns[c].Loader.Load(block, scratch), valid, groups, rows, Pointer(_states) + (long)only * Stride + c, Stride, scratch);
            }
        }

        /// <summary>Takes in the states of <paramref name="other"/>: those of its group <c>first + g</c> into those of <c>groups[g]</c>.</summary>
        public void Merge(Deviations other, ReadOnlySpan<int> groups, int first)
        {
            if (Stride == 0) return;
            Deviation* states = Pointer(_states), others = Pointer(other._states) + (long)first * Stride;
            for (int g = 0; g < groups.Length; g++)
            {
                Deviation* state = states + (long)groups[g] * Stride;
                for (int c = 0; c < Stride; c++) state[c].Merge(*others++);
            }
        }

        public ColumnBlock Read(int state, int start, int length, AggKind kind, BlockScratch scratch)
        {
            (int ddof, bool root) = kind is AggKind.Std std ? (std.ddof, true) : (((AggKind.Var)kind).ddof, false);
            double* result = scratch.RentPointer<double>(length);
            Span<ulong> valid = scratch.RentMask(length);
            valid.Clear();
            Deviation* states = Pointer(_states) + (long)start * Stride + state;
            for (int i = 0; i < length; i++) valid[i >> 6] |= (states[(long)i * Stride].Read(ddof, root, out result[i]) ? 1UL : 0) << (i & 63);
            ColumnBlock block = ColumnBlock.Flat(StorageType.Float64, result, null, length);
            if (Masks.IsFull(valid, length)) return block;
            fixed (ulong* bits = valid) block.Valid = bits; // scratch: native memory, whose address holds
            return block;
        }

        public void Reorder(ReadOnlySpan<int> order) => _states.Reorder(order, Stride);

        public void Reserve(int count) => _states.Reserve(count * Stride);

        public void Put(Deviations part, int count, int at) => part._states.AsSpan(0, count * Stride).CopyTo(_states.AsSpan(at * Stride));

        public void Dispose() => _states.Dispose();
    }

    /// <summary>
    /// Sums of decimals, exact whatever the order: 128 bits, and once some sum might leave them the times each did
    /// (<see cref="AggregateKernels.AddCarrying(ref Int128, ref long, Int128)"/>).
    /// </summary>
    private sealed class WideSums : Sums<Int128>
    {
        /// <summary>The digits of which 2^62 values have a sum of 128 bits.</summary>
        private const int AlwaysFit = 19;

        private readonly List<int> _digits = [];
        private readonly List<UInt128> _reach = []; // what no partial sum is beyond, by the bounds of the blocks added
        private readonly NativeArray<long> _carries = new();
        private bool _carrying;

        public int Of(int input, int digits)
        {
            int state = Of(input, new NumberLoader<Int128, Int128>());
            if (state < _digits.Count) return state;
            _digits.Add(digits);
            _reach.Add(0);
            return state;
        }

        public override void Grow(int from, int to)
        {
            base.Grow(from, to);
            if (_carrying) Extend(_carries, from * Stride, to * Stride, 0);
        }

        protected override void Add(Int128** values, int* bounds, int* groups, int only, int rows)
        {
            for (int c = 0; c < Stride && !_carrying; c++)
            {
                if (_digits[c] <= AlwaysFit) continue;
                if (bounds[c] == 0) bounds[c] = DecimalBlocks.BoundOf(new(values[c], rows));
                UInt128 most = bounds[c] + BitOperations.Log2((uint)rows) + 1 < 127 ? (UInt128)(uint)rows << bounds[c] : UInt128.MaxValue / 2;
                _reach[c] += most;
                if (_reach[c] >= (UInt128)Int128.MaxValue) StartCarrying();
            }
            if (!_carrying)
            {
                base.Add(values, bounds, groups, only, rows);
                return;
            }
            long first = (long)only * Stride;
            for (int c = 0; c < Stride; c++) AggregateKernels.AddCarrying(values[c], groups, rows, Pointer(States) + first + c, Pointer(_carries) + first + c, Stride);
        }

        public void Merge(WideSums other, ReadOnlySpan<int> groups, int first)
        {
            for (int c = 0; c < Stride && !_carrying; c++)
            {
                _reach[c] += other._reach[c]; // each below 2^127
                if (other._carrying || _reach[c] >= (UInt128)Int128.MaxValue) StartCarrying();
            }
            if (!_carrying)
            {
                base.Merge(other, groups, first);
                return;
            }
            Int128* states = Pointer(States), others = Pointer(other.States);
            for (int g = 0; g < groups.Length; g++)
            {
                for (int c = 0; c < Stride; c++)
                {
                    int from = (first + g) * Stride + c, to = groups[g] * Stride + c;
                    ref long carries = ref _carries.At(to);
                    AggregateKernels.AddCarrying(ref states[to], ref carries, others[from]);
                    if (other._carrying) carries += other._carries.At(from);
                }
            }
        }

        public void Reserve(int count, WideSums[] parts)
        {
            Reserve(count);
            _carrying = parts.Any(static p => p._carrying);
            if (_carrying) _carries.Reserve(count * Stride);
        }

        public override void Put(Sums<Int128> part, int count, int at)
        {
            base.Put(part, count, at);
            if (!_carrying) return;
            WideSums wide = (WideSums)part;
            Span<long> carries = _carries.AsSpan(at * Stride, count * Stride);
            if (wide._carrying) wide._carries.AsSpan(0, carries.Length).CopyTo(carries);
            else carries.Clear();
        }

        /// <summary>No sums yet.</summary>
        public void Clear()
        {
            _carrying = false;
            for (int c = 0; c < _reach.Count; c++) _reach[c] = 0;
        }

        private void StartCarrying()
        {
            _carrying = true;
            Extend(_carries, 0, States.Capacity, 0);
        }

        public override void Reorder(ReadOnlySpan<int> order)
        {
            base.Reorder(order);
            if (_carrying) _carries.Reorder(order, Stride);
        }

        public ColumnBlock Read(int state, int start, int length, ScalarExpr shown, BlockScratch scratch)
        {
            ColumnBlock sums = Read<Int128>(state, start, length, scratch);
            var values = (Int128*)sums.Values;
            for (int i = 0; i < length; i++)
            {
                if (!DecimalMath.Fits(values[i], DecimalMath.MaxDigits) || _carrying && _carries.At((start + i) * Stride + state) != 0)
                    throw new OverflowException($"A total has more than the {DecimalMath.MaxDigits} digits a decimal holds: {ExactExpressions.Text(shown)}");
            }
            return sums;
        }

        public override void Dispose()
        {
            base.Dispose();
            _carries.Dispose();
        }
    }

    /// <summary>
    /// The distinct values of an input in each group, null as one of them, counted: every pair of a group and a value is kept once.
    /// With <paramref name="keep"/> (the column of a condition; -1: none) the values of the rows it is true for alone.
    /// </summary>
    private sealed class Distincts(int input, int keep, IArrowType type) : IDisposable
    {
        /// <summary>The column of the condition whose rows alone are counted; -1: every row.</summary>
        public int Keep => keep;

        /// <summary>Takes the values of a block's rows, of those <paramref name="condition"/> is true for where there is one.</summary>
        public void Add(in ColumnBlock block, ColumnBlock? condition, int* groups, int only, int rows, BlockScratch scratch)
        {
            if (condition is not { } holds || rows == 0)
            {
                Add(block, groups, only, rows, scratch);
                return;
            }
            Span<ulong> kept = scratch.RentMask(rows);
            int count = True(holds, kept, scratch);
            if (count == rows) Add(block, groups, only, rows, scratch);
            if (count == 0 || count == rows) return;
            int* taken = scratch.RentPointer<int>(count), groupOf = groups == null ? null : scratch.RentPointer<int>(count); // every one is written
            int at = 0;
            for (int w = 0; w < kept.Length; w++)
            {
                for (ulong word = kept[w]; word != 0; word &= word - 1)
                {
                    int row = (w << 6) + BitOperations.TrailingZeroCount(word);
                    if (groupOf != null) groupOf[at] = groups[row];
                    taken[at++] = row;
                }
            }
            Add(BlockKernels.Take(block, taken, count, nullRows: false, scratch), groupOf, only, count, scratch);
        }

        private readonly KeyGroups _pairs = new(2);
        private readonly IArrowType[] _types = [Int32Type.Default, type];
        private readonly StorageType _storage = ValueTypes.IsBytes(type) ? StorageType.Views : StorageTypes.Of(type);
        private readonly NativeArray<long> _counts = new();
        private readonly NativeArray<int> _groupOf = new(); // of each pair
        private bool _sealed; // the pairs are in order of their groups

        public int Input => input;

        public int Pairs => _pairs.Count;

        public bool IsSealed => _sealed;

        public long BytesUsed => _pairs.TextBytes;

        public ReadOnlySpan<long> Counts(int start, int length) => _counts.AsSpan(start, length);

        public void Grow(int from, int to) => Extend(_counts, from, to, 0);

        public void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch)
        {
            Span<ColumnBlock> pair = scratch.Rent<ColumnBlock>(2);
            pair[0] = ColumnBlock.Flat(StorageType.Int32, groups == null ? &only : groups, null, rows);
            if (groups == null) pair[0].Encoding = BlockEncoding.Constant;
            pair[1] = block;
            int* pairs = scratch.RentPointer<int>(rows);
            int next = _pairs.Count;
            _pairs.Assign(pair, _types, new(pairs, rows), scratch);
            if (next == _pairs.Count) return;
            _groupOf.Grow(_pairs.Count, next);
            // Pairs are numbered as they appear: a row brings a new one when its number is the next.
            for (int i = 0; next < _pairs.Count; i++)
            {
                if (pairs[i] != next) continue;
                int group = groups == null ? only : groups[i];
                _groupOf.At(next++) = group;
                _counts.At(group)++;
            }
        }

        /// <summary>Takes in the pairs of the groups of <paramref name="other"/> from <paramref name="first"/> on: all, or some of one that is sealed.</summary>
        public void Merge(Distincts other, ReadOnlySpan<int> groups, int first)
        {
            using BlockScratch scratch = new();
            int from = 0, end = other.Pairs;
            if (other._sealed) (from, end) = (other.FirstOf(first), other.FirstOf(first + groups.Length));
            for (int start = from; start < end; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, end - start);
                int* ours = scratch.RentPointer<int>(length);
                for (int i = 0; i < length; i++) ours[i] = groups[other._groupOf.At(start + i) - first];
                Add(other._pairs.Keys(1, start, length, _storage, scratch), ours, 0, length, scratch);
            }
        }

        // The first pair of a group or of one behind it.
        private int FirstOf(int group)
        {
            int low = 0, high = Pairs;
            while (low < high)
            {
                int middle = (int)(((uint)low + (uint)high) >> 1);
                if (_groupOf.At(middle) < group) low = middle + 1;
                else high = middle;
            }
            return low;
        }

        /// <summary>The pairs in the order their groups are about to get; the counts are left. No more are added.</summary>
        public void Seal(ReadOnlySpan<int> order)
        {
            using NativeArray<int> starts = new(order.Length + 1), renumbered = new(Math.Max(1, order.Length)), sorted = new(Math.Max(1, Pairs)), groups = new(Math.Max(1, Pairs));
            Span<int> next = starts.AsSpan(0, order.Length + 1);
            next.Clear();
            for (int g = 0; g < order.Length; g++) renumbered.At(order[g]) = g;
            for (int p = 0; p < Pairs; p++) next[renumbered.At(_groupOf.At(p)) + 1]++;
            for (int g = 0; g < order.Length; g++) next[g + 1] += next[g];
            for (int p = 0; p < Pairs; p++)
            {
                int group = renumbered.At(_groupOf.At(p)), at = next[group]++;
                (sorted.At(at), groups.At(at)) = (p, group);
            }
            int pairs = Pairs;
            _pairs.Seal(sorted.AsSpan(0, pairs));
            groups.AsSpan(0, pairs).CopyTo(_groupOf.Span);
            _sealed = true;
        }

        public void Reserve(int count) => _counts.Reserve(count);

        /// <summary>The counts of a part, without its pairs.</summary>
        public void Put(Distincts part, int count, int at) => part._counts.AsSpan(0, count).CopyTo(_counts.AsSpan(at));

        /// <summary>The counts in another order: the pairs are not asked for again.</summary>
        public void Reorder(ReadOnlySpan<int> order) => _counts.Reorder(order);

        public void Clear() => _pairs.Clear();

        /// <summary>Nothing but the counts is read from now on.</summary>
        public void Settle()
        {
            _pairs.Dispose();
            _groupOf.Dispose();
        }

        public void Dispose()
        {
            _pairs.Dispose();
            _counts.Dispose();
            _groupOf.Dispose();
        }
    }

    /// <summary>
    /// Every value of an input in each group, nulls left out, as often as it comes: what a median and the quantiles of the input are
    /// picked from once a group has all its rows. They are put in order then, by group and by value (NaN the largest, -0 before 0), and
    /// each pick is the value at a place among those of its group, or lies between two of them. Until then they only grow: none is
    /// written anywhere else, and where the process's data pass what it may hold meanwhile (<see cref="HeldValues"/>) the query fails.
    /// </summary>
    private abstract class Collected(int input) : IDisposable
    {
        public int Input => input;

        /// <summary>The values held.</summary>
        public abstract int Count { get; }

        /// <summary>The bytes it holds beside a number for each value, about: of the values of a group's list (a median's are numbers).</summary>
        public virtual long BytesUsed => 0;

        /// <summary>Whether the values lie group after group: those of some groups can be taken without the others.</summary>
        public abstract bool IsSealed { get; }

        /// <summary>The number of the pick an aggregate is, a new one when no other asked for the same.</summary>
        public abstract int Of(AggKind kind);

        /// <summary>Takes the values of a block's rows; their places in the order of all are <paramref name="places"/>, or, without those, from <paramref name="first"/> on.</summary>
        public abstract void Add(in ColumnBlock block, int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch);

        /// <summary>Takes in the values of the groups of <paramref name="other"/> from <paramref name="first"/> on: all, or some of one that is sealed.</summary>
        public abstract void Merge(Collected other, ReadOnlySpan<int> groups, int first);

        /// <summary>The values in the order their groups are about to get. No more are added.</summary>
        public abstract void Seal(ReadOnlySpan<int> order);

        /// <summary>Makes the picks of <paramref name="count"/> groups, which have all their values. No more are added.</summary>
        public abstract void Pick(int count);

        /// <summary>Room for the picks of <paramref name="count"/> groups, to be put there: it holds no values.</summary>
        public abstract void Reserve(int count);

        /// <summary>The picks of the <paramref name="count"/> groups of a part, made here, as those of the groups from <paramref name="at"/> on.</summary>
        public abstract void Put(Collected part, int count, int at);

        /// <summary>The picks in another order; before they are made, the values were put in it (<see cref="Seal"/>).</summary>
        public abstract void Reorder(ReadOnlySpan<int> order);

        public abstract ColumnBlock Read(int pick, int start, int length, BlockScratch scratch);

        public abstract void Clear();

        /// <summary>Nothing but the picks is read from now on.</summary>
        public abstract void Settle();

        public abstract void Dispose();
    }

    private sealed class Collected<T>(int input, bool floating, bool keyed, ScalarExpr shown) : Collected(input) where T : unmanaged, INumber<T>
    {
        private readonly List<Quantile> _picks = [];
        private NativeArray<T> _values = new();
        private NativeArray<int> _groupOf = new(); // of each value, where there are keys: else all are of the one group
        private int _length;
        private bool _sealed; // the values lie group after group
        private bool _picked;

        /// <summary>A median or a quantile: the value a <see cref="Fraction"/> of the way through those of a group, between two of them (a Double) or the first whose share reaches it.</summary>
        private sealed class Quantile(double fraction, bool between) : IDisposable
        {
            // The fraction as it is written, by the fewest digits that give the double: what the double itself holds of 0.07, times 100, is more than 7.
            private readonly decimal _share = decimal.Parse(fraction.ToString("R", System.Globalization.CultureInfo.InvariantCulture), System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture);

            public double Fraction => fraction;

            public bool Between => between;

            public NativeArray<double> Doubles { get; } = new();

            public NativeArray<T> Values { get; } = new();

            /// <summary>Room for the picks of so many groups: 0 where a group has no value, which is not read.</summary>
            public void Reserve(int count)
            {
                if (between) Extend(Doubles, 0, Math.Max(1, count), 0);
                else Extend(Values, 0, Math.Max(1, count), T.Zero);
            }

            /// <summary>The pick of a group from its values in order, NaN first: <paramref name="nans"/> of them, which count as the largest.</summary>
            public void Set(int group, ReadOnlySpan<T> values, int nans)
            {
                if (between) Doubles.At(group) = AggregateKernels.Between(values, nans, fraction);
                else Values.At(group) = AggregateKernels.Placed(values, nans, AggregateKernels.PlaceOf(_share, values.Length));
            }

            public void Dispose()
            {
                Doubles.Dispose();
                Values.Dispose();
            }
        }

        public override int Count => _length;

        public override bool IsSealed => _sealed;

        public override int Of(AggKind kind)
        {
            var (fraction, between) = kind is AggKind.Quantile quantile ? (quantile.prob, quantile.interpolation.IsLinear) : (0.5, true);
            int known = _picks.FindIndex(p => p.Fraction == fraction && p.Between == between);
            if (known >= 0) return known;
            _picks.Add(new(fraction, between));
            return _picks.Count - 1;
        }

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch)
        {
            if (rows == 0 || block.Storage == StorageType.Null) return;
            int words = Masks.Words(rows);
            ulong* valid = scratch.RentPointer<ulong>(words);
            if (block.LoadValid(new(valid, words))) valid = null;
            T* values = AggregateKernels.Values<T, T>(block, T.Zero, scratch);
            Room(rows);
            T* target = _values.Pointer + _length;
            int* groupOf = keyed ? _groupOf.Pointer + _length : null;
            if (valid == null)
            {
                new ReadOnlySpan<T>(values, rows).CopyTo(new(target, rows));
                if (groupOf != null)
                {
                    if (groups != null) new ReadOnlySpan<int>(groups, rows).CopyTo(new(groupOf, rows));
                    else new Span<int>(groupOf, rows).Fill(only);
                }
                _length += rows;
                return;
            }
            // Every row is written where the next value belongs: one without a value is written over.
            int count = 0;
            for (int i = 0; i < rows; i++)
            {
                target[count] = values[i];
                if (groupOf != null) groupOf[count] = groups != null ? groups[i] : only;
                count += (int)(valid[i >> 6] >> (i & 63) & 1);
            }
            _length += count;
        }

        // Room for so many values more.
        private void Room(int more)
        {
            long needed = (long)_length + more;
            if (needed <= _values.Capacity && (!keyed || needed <= _groupOf.Capacity)) return;
            if (needed > System.Array.MaxLength) throw new NotSupportedException($"{needed} values at once are more than a query holds: {ExactExpressions.Text(shown)}");
            _values.Grow((int)needed, _length);
            if (keyed) _groupOf.Grow((int)needed, _length);
            HeldValues.Check(shown, needed);
        }

        public override void Merge(Collected other, ReadOnlySpan<int> groups, int first)
        {
            var from = (Collected<T>)other;
            var (start, end) = from.IsKeyed && from._sealed ? (from.FirstOf(first), from.FirstOf(first + groups.Length)) : (0, from._length);
            int count = end - start;
            if (count == 0) return;
            Room(count);
            from._values.AsSpan(start, count).CopyTo(_values.AsSpan(_length));
            if (keyed)
            {
                Span<int> ours = _groupOf.AsSpan(_length, count);
                if (!from.IsKeyed) ours.Fill(groups[0]);
                else
                {
                    ReadOnlySpan<int> theirs = from._groupOf.AsSpan(start, count);
                    for (int i = 0; i < count; i++) ours[i] = groups[theirs[i] - first];
                }
            }
            _length += count;
        }

        private bool IsKeyed => keyed;

        // The first value of a group or of one behind it, of values that lie group after group.
        private int FirstOf(int group)
        {
            int low = 0, high = _length;
            while (low < high)
            {
                int middle = (int)(((uint)low + (uint)high) >> 1);
                if (_groupOf.At(middle) < group) low = middle + 1;
                else high = middle;
            }
            return low;
        }

        public override void Seal(ReadOnlySpan<int> order)
        {
            if (keyed) Arrange(order, order.Length);
            _sealed = true;
        }

        // The values group after group, each group's as they came: the groups in `order`, or, without one, as they are numbered.
        private void Arrange(ReadOnlySpan<int> order, int count)
        {
            if (_length == 0) return;
            using NativeArray<int> starts = new(count + 1), renumbered = new(Math.Max(1, count));
            Span<int> next = starts.AsSpan(0, count + 1), now = renumbered.AsSpan(0, count);
            next.Clear(); // counted up
            for (int g = 0; g < count; g++) now[order.IsEmpty ? g : order[g]] = g;
            ReadOnlySpan<int> groupOf = _groupOf.AsSpan(0, _length);
            foreach (int group in groupOf) next[now[group] + 1]++;
            for (int g = 0; g < count; g++) next[g + 1] += next[g];
            NativeArray<T> values = new(_length);
            NativeArray<int> groups;
            try
            {
                groups = new(_length);
            }
            catch
            {
                values.Dispose();
                throw;
            }
            for (int v = 0; v < groupOf.Length; v++)
            {
                int group = now[groupOf[v]], at = next[group]++;
                (values.At(at), groups.At(at)) = (_values.At(v), group);
            }
            _values.Dispose();
            _groupOf.Dispose();
            (_values, _groupOf) = (values, groups);
        }

        public override void Pick(int count)
        {
            if (_picked) return;
            foreach (Quantile pick in _picks) pick.Reserve(count);
            _picked = true;
            if (keyed && !_sealed && !InOrder()) Arrange([], count);
            _sealed = true;
            for (int start = 0; start < _length;)
            {
                int group = 0, end = _length;
                if (keyed)
                {
                    group = _groupOf.At(start);
                    end = start + 1;
                    while (end < _length && _groupOf.At(end) == group) end++;
                }
                Span<T> values = _values.AsSpan(start, end - start);
                int nans = AggregateKernels.Order(values, floating);
                foreach (Quantile pick in _picks) pick.Set(group, values, nans);
                start = end;
            }

            bool InOrder()
            {
                ReadOnlySpan<int> groups = _groupOf.AsSpan(0, _length);
                for (int v = 1; v < groups.Length; v++)
                {
                    if (groups[v] < groups[v - 1]) return false;
                }
                return true;
            }
        }

        public override void Reserve(int count)
        {
            foreach (Quantile pick in _picks) pick.Reserve(count);
            _picked = true;
        }

        public override void Put(Collected part, int count, int at)
        {
            var from = (Collected<T>)part;
            from.Pick(count);
            for (int p = 0; p < _picks.Count; p++)
            {
                if (_picks[p].Between) from._picks[p].Doubles.AsSpan(0, count).CopyTo(_picks[p].Doubles.AsSpan(at));
                else from._picks[p].Values.AsSpan(0, count).CopyTo(_picks[p].Values.AsSpan(at));
            }
        }

        public override void Reorder(ReadOnlySpan<int> order)
        {
            if (!_picked) return;
            foreach (Quantile pick in _picks)
            {
                if (pick.Between) pick.Doubles.Reorder(order);
                else pick.Values.Reorder(order);
            }
        }

        public override ColumnBlock Read(int pick, int start, int length, BlockScratch scratch)
        {
            if (!_picked) throw new InvalidOperationException("A median is read once its groups are settled.");
            return _picks[pick].Between ? ColumnBlock.Flat(StorageTypes.Of<double>(), _picks[pick].Doubles.Pointer + start, null, length)
                : ColumnBlock.Flat(StorageTypes.Of<T>(), _picks[pick].Values.Pointer + start, null, length);
        }

        public override void Clear() => (_length, _sealed, _picked) = (0, false, false);

        public override void Settle()
        {
            _values.Dispose();
            _groupOf.Dispose();
            _length = 0;
        }

        public override void Dispose()
        {
            Settle();
            foreach (Quantile pick in _picks) pick.Dispose();
        }
    }

    private readonly struct CollectedOf(int input, bool keyed, ScalarExpr shown) : INumericVisitor<Collected>
    {
        public Collected Visit<T>(bool floating) where T : unmanaged, INumber<T> => new Collected<T>(input, floating, keyed, shown);
    }

    /// <summary>The least or greatest value of an input in each group; what a group without values holds is not read.</summary>
    private abstract class Extremes(AggKind kind, int input) : IDisposable
    {
        public AggKind Kind => kind;

        public int Input => input;

        /// <summary>The bytes of the strings among its states.</summary>
        public virtual long BytesUsed => 0;

        public abstract void Grow(int from, int to);

        public abstract void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch);

        /// <summary>Picks among each state of <paramref name="other"/>, of the same type, and that of its group here.</summary>
        public abstract void Merge(Extremes other, ReadOnlySpan<int> groups, int first);

        public abstract void Reserve(int count, int parts);

        public abstract void Put(Extremes part, int number, int count, int at);

        public abstract ColumnBlock Read(int start, int length, BlockScratch scratch);

        public virtual void Clear()
        {
        }

        public abstract void Reorder(ReadOnlySpan<int> order);

        public abstract void Dispose();
    }

    private sealed class Extremes<T, TPick>(AggKind kind, int input, bool floating) : Extremes(kind, input) where T : unmanaged, INumber<T> where TPick : struct, IExtremum
    {
        private readonly T _identity = TPick.Identity<T>(floating);
        private readonly NativeArray<T> _states = new();

        public override void Grow(int from, int to) => Extend(_states, from, to, _identity);

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch)
        {
            T* values = AggregateKernels.Values<T, T>(block, _identity, scratch);
            if (groups != null) AggregateKernels.Pick<T, TPick>(values, groups, rows, Pointer(_states));
            else _states.At(only) = TPick.Pick(_states.At(only), TPick.Pick(new ReadOnlySpan<T>(values, rows)));
        }

        public override void Reserve(int count, int parts) => _states.Reserve(count);

        public override void Put(Extremes part, int number, int count, int at) => ((Extremes<T, TPick>)part)._states.AsSpan(0, count).CopyTo(_states.AsSpan(at));

        public override void Merge(Extremes other, ReadOnlySpan<int> groups, int first)
        {
            NativeArray<T> others = ((Extremes<T, TPick>)other)._states;
            for (int g = 0; g < groups.Length; g++) _states.At(groups[g]) = TPick.Pick(_states.At(groups[g]), others.At(first + g));
        }

        public override ColumnBlock Read(int start, int length, BlockScratch scratch) => ColumnBlock.Flat(StorageTypes.Of<T>(), Pointer(_states) + start, null, length);

        public override void Reorder(ReadOnlySpan<int> order) => _states.Reorder(order);

        public override void Dispose() => _states.Dispose();
    }

    /// <summary>Of booleans, false below true: kept as the numbers 0 and 1, read as bits.</summary>
    private sealed class BitExtremes(AggKind kind, int input) : Extremes(kind, input)
    {
        private readonly Extremes _numbers = kind.IsMin || kind.IsMinNanLargest ? new Extremes<byte, AggregateKernels.Least>(kind, input, false) : new Extremes<byte, AggregateKernels.GreatestNanLargest>(kind, input, false);

        public override void Grow(int from, int to) => _numbers.Grow(from, to);

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch)
        {
            // The validity of the rows is kept: a null is no value to pick.
            ColumnBlock numbers = block.Storage == StorageType.Null ? block : BlockKernels.FromBits<byte>(block, scratch);
            _numbers.Add(numbers, groups, only, rows, scratch);
        }

        public override void Merge(Extremes other, ReadOnlySpan<int> groups, int first) => _numbers.Merge(((BitExtremes)other)._numbers, groups, first);

        public override void Reserve(int count, int parts) => _numbers.Reserve(count, parts);

        public override void Put(Extremes part, int number, int count, int at) => _numbers.Put(((BitExtremes)part)._numbers, number, count, at);

        public override ColumnBlock Read(int start, int length, BlockScratch scratch)
        {
            ReadOnlySpan<byte> numbers = _numbers.Read(start, length, scratch).As<byte>();
            int words = Masks.Words(length);
            ulong* bits = scratch.RentPointer<ulong>(words);
            new Span<ulong>(bits, words).Clear(); // set by OR
            // What a group without values holds (the identity) is not read: any bit does.
            for (int i = 0; i < length; i++) bits[i >> 6] |= (ulong)(numbers[i] & 1) << (i & 63);
            return ColumnBlock.Flat(StorageType.Bit, bits, null, length);
        }

        public override void Reorder(ReadOnlySpan<int> order) => _numbers.Reorder(order);

        public override void Dispose() => _numbers.Dispose();
    }

    /// <summary>Of strings and binaries, by their bytes.</summary>
    private sealed class TextExtremes(AggKind kind, int input) : Extremes(kind, input)
    {
        private readonly TextSlots _values = new();
        private readonly bool _greatest = kind.IsMax || kind.IsMaxNanLargest;

        public override long BytesUsed => _values.BytesUsed;

        public override void Grow(int from, int to) => _values.Grow(from, to);

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch) => _values.Pick(block, groups, only, _greatest, scratch);

        public override void Merge(Extremes other, ReadOnlySpan<int> groups, int first) => _values.Pick(((TextExtremes)other)._values, groups, first, _greatest);

        public override void Reserve(int count, int parts) => _values.Reserve(count, parts);

        public override void Put(Extremes part, int number, int count, int at) => _values.Put(((TextExtremes)part)._values, number, count, at);

        public override ColumnBlock Read(int start, int length, BlockScratch scratch) => _values.Read(start, length, scratch);

        public override void Reorder(ReadOnlySpan<int> order) => _values.Reorder(order);

        public override void Clear() => _values.Clear();

        public override void Dispose() => _values.Dispose();
    }

    /// <summary>
    /// The aggregates that take a value of each group's first row, or of its <paramref name="last"/> one: of all its rows, or of those with
    /// a value of the input <paramref name="nonNull"/> (-1: all), of those a condition is true for (<paramref name="keep"/>: its column; -1: all);
    /// the first or the last in the order of the rows, or in that of keys (<paramref name="by"/>).
    /// </summary>
    private sealed class Picked(bool last, int nonNull, int keep, ListKey[] by)
    {
        /// <summary>
        /// The keys the rows are in order by (over the sink's inputs); none: in the order of the rows. With keys the row a group goes by
        /// is the first (the last) in the order of the keys as a sort puts rows, of rows equal in all keys the first (the last) by
        /// its place: the keys of that row are kept (<see cref="KeySlots"/>), no other row's.
        /// </summary>
        public ListKey[] By => by;

        /// <summary>Where the keys of each group's row are kept, among the table's values.</summary>
        public int[] KeySlots { get; } = new int[by.Length];

        /// <summary>For each group the row of a block it may go by, while that block is looked at (-1: none); with keys alone.</summary>
        public NativeArray<int> Candidates { get; } = new();

        public void Grow(int from, int to)
        {
            Places.Grow(from, to);
            if (by.Length == 0) return;
            Candidates.Grow(to, from);
            Candidates.AsSpan(from, to - from).Fill(-1);
        }

        public void Dispose()
        {
            Places.Dispose();
            Candidates.Dispose();
        }

        public bool Last => last;

        public int NonNull => nonNull;

        /// <summary>The column of a condition whose rows alone count; -1: every row.</summary>
        public int Keep => keep;

        public RowPlaces Places { get; } = new(last, skips: nonNull >= 0 || keep >= 0);

        /// <summary>What is taken of the row: the input, and where its values are kept.</summary>
        public List<(int Input, int Values)> Values { get; } = [];
    }

    private readonly struct ExtremesOf(AggKind kind, int input) : INumericVisitor<Extremes>
    {
        public Extremes Visit<T>(bool floating) where T : unmanaged, INumber<T> =>
            // Without NaN the two orders are one.
            kind.IsMin ? new Extremes<T, AggregateKernels.Least>(kind, input, floating)
            : kind.IsMax ? floating ? new Extremes<T, AggregateKernels.Greatest>(kind, input, floating) : new Extremes<T, AggregateKernels.GreatestNanLargest>(kind, input, floating)
            : kind.IsMinNanLargest ? floating ? new Extremes<T, AggregateKernels.LeastNanLargest>(kind, input, floating) : new Extremes<T, AggregateKernels.Least>(kind, input, floating)
            : new Extremes<T, AggregateKernels.GreatestNanLargest>(kind, input, floating);
    }
}

/// <summary>
/// What the process's data may hold while an aggregate keeps every value of its groups (a median, a quantile): past it the query
/// fails, naming the aggregate, before the system ends the process. The bytes are those of <see cref="NativeMemoryLedger"/>, whoever
/// holds them, looked at as the values of a table get more room.
/// </summary>
internal static class HeldValues
{
    /// <summary>The bytes: half of what the process may have, and 256 MiB at least.</summary>
    public static long MostBytes { get; set; } = Math.Max(256L << 20, GC.GetGCMemoryInfo().TotalAvailableMemoryBytes / 2);

    /// <exception cref="NotSupportedException">The data hold more.</exception>
    public static void Check(ScalarExpr shown, long values)
    {
        long held = NativeMemoryLedger.Bytes, most = MostBytes;
        if (held <= most) return;
        throw new NotSupportedException(
            $"{ExactExpressions.Text(shown)} keeps every value until its groups are complete: with {values} of them in one table the data in memory take {held >> 20} MiB, more than the {most >> 20} MiB "
            + "they may. It needs fewer rows (a filter before it), or rows that come in the order of the grouping keys: a group's values are then let go of as the group ends.");
    }
}

/// <summary>
/// Rows of an <see cref="AggregateSink"/> that are not grouped yet, only put in order of partitions: where grouping them would make
/// hardly fewer, a table of each thread's own is work done twice. The table a partition ends in takes them.
/// </summary>
internal sealed unsafe class PartitionedRows : IPartialGathering
{
    /// <summary>The rows it takes, for each group a table would (<see cref="EngineOptions.RowsApart"/>).</summary>
    private const int RowsPerGroup = 4;

    /// <summary>How many of these come after one another before a table looks again whether the rows have become ones to group.</summary>
    private const int MostInARow = 15;

    private readonly AggregateSink _sink;
    private readonly RowGatherer _rows;
    private readonly int[] _starts = new int[KeyGroups.Partitions + 1];
    private readonly int _before; // how many came before it
    private readonly List<(int Row, Int128 Place)> _runs = []; // where the places of the rows do not follow from the one before: from which row on, and its place
    private readonly NativeArray<int> _order = new(); // of the rows by partition, where their places are asked for
    private TakenRows? _sorted;
    private int _count;
    private long _bytes; // of long strings

    public PartitionedRows(AggregateSink sink, int before = 0)
    {
        (_sink, _before) = (sink, before);
        _rows = new([.. sink.Inputs.Select(r => new KeptColumn(r, TypeOf(r)))]);

        // As blocks hold it: strings as views. (What is neither a key, a value nor a column of a step over a list's rows is a condition.)
        IArrowType TypeOf(int register) => (sink.Keys.Where(k => k.Register == register).Select(static k => k.Type).FirstOrDefault()
            ?? sink.Aggregates.FirstOrDefault(a => a.Input == register)?.InputType
            ?? sink.Aggregates.SelectMany(static a => a.Steps).SelectMany(static s => s.Columns).Where(k => k.Register == register).Select(static k => k.Type).FirstOrDefault() ?? BooleanType.Default) switch
        {
            StringType => StringViewType.Default,
            BinaryType => BinaryViewType.Default,
            var type => type,
        };
    }

    public int Rows => _count / RowsPerGroup;

    /// <summary>Known once it is partitioned.</summary>
    public long Held => Math.Max(Rows, _bytes / IPartialGathering.BytesOfARow);

    public bool Partitions => true;

    /// <summary>The place of the row that comes next.</summary>
    public Int128 NextPlace => _runs is [.., var (row, place)] ? place + (_count - row) : 0;

    public void Begin(long number, IPartialGathering? after = null) => _runs.Add((_count, AggregateTable.PlaceOf(number, after)));

    public IPartialGathering Next() => _before + 1 < MostInARow ? new PartitionedRows(_sink, _before + 1) : new AggregateTable(_sink);

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        _rows.Append(columns, length, scratch, share);
        _count += length;
    }

    public void Partition()
    {
        using NativeArray<int> order = new(Math.Max(1, _count));
        Span<int> rows = order.AsSpan(0, _count);
        using RecordBatch batch = _rows.Take(threads: 1);
        if (_count > 0)
        {
            using ArrowBlocks blocks = new();
            using BlockScratch scratch = new();
            using KeyGroups hashing = new(_sink.Keys.Length);
            blocks.Open([.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column)], views: true);
            hashing.Partition([.. _sink.Keys.Select(k => blocks.Block(_sink.Inputs.IndexOf(k.Register), 0, _count, scratch))], [.. _sink.Keys.Select(static k => k.Type)], rows, _starts, scratch);
        }
        int[] all = [.. Enumerable.Range(0, batch.ColumnCount)];
        _sorted = new(batch, rows, all, all);
        using (BlockScratch reading = new())
        {
            foreach (int c in all) _bytes += _count == 0 ? 0 : BlockKernels.LongBytes(_sorted.Block(c, 0, _count, reading));
        }
        if (!_sink.ReadsOrder) return;
        _order.Reserve(Math.Max(1, _count));
        rows.CopyTo(_order.Span);
    }

    /// <summary>The rows of the partitions from <paramref name="low"/> to before <paramref name="high"/> into their table; from any thread.</summary>
    public void AppendTo(AggregateTable table, int low, int high)
    {
        using BlockScratch scratch = new();
        for (int start = _starts[low]; start < _starts[high]; start += Step)
        {
            scratch.Reset();
            int length = Math.Min(Step, _starts[high] - start);
            Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(_sink.Inputs.Length);
            for (int c = 0; c < columns.Length; c++) columns[c] = _sorted!.Block(c, start, length, scratch);
            table.Append(columns, length, _sink.ReadsOrder ? Places(start, length, scratch) : null, scratch);
        }
    }

    // The places of rows by partition. Those of a partition are in the order they came: so are the runs they are of.
    private Int128* Places(int start, int length, BlockScratch scratch)
    {
        Int128* places = scratch.RentPointer<Int128>(length);
        for (int i = 0, run = 0; i < length; i++)
        {
            int row = _order.At(start + i);
            if (row < _runs[run].Row) run = 0; // the next partition
            while (run + 1 < _runs.Count && _runs[run + 1].Row <= row) run++;
            places[i] = _runs[run].Place + (row - _runs[run].Row);
        }
        return places;
    }

    private const int Step = 2048;

    public IGathering? Combine(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop)
    {
        using AggregateTable none = new(_sink);
        return none.Combine(parts, threads, stop);
    }

    public IReadOnlyList<IPartialGathering>? Condense(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop)
    {
        using AggregateTable none = new(_sink);
        return none.Condense(parts, threads, stop);
    }

    public void Merge(IPartialGathering other) => throw new NotSupportedException();

    public IRowBlocks Finish(int threads, StopFlag stop) => throw new NotSupportedException();

    public void Dispose()
    {
        _rows.Dispose();
        _order.Dispose();
        _sorted?.Dispose();
    }
}
