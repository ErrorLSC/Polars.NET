using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>A literal's value: its type, how a block stores it, and its bytes (null for a null).</summary>
internal sealed unsafe record Literal(IArrowType Type, StorageType Storage, byte[]? Bytes)
{
    /// <summary>A block of no rows yet with the value for each, in memory of <paramref name="lasting"/>.</summary>
    public ColumnBlock Load(BlockScratch lasting)
    {
        if (Bytes is null) return ColumnBlock.Nulls(0);
        byte* value = lasting.RentPointer<byte>(Math.Max(16, Bytes.Length));
        Bytes.CopyTo(new Span<byte>(value, Bytes.Length));
        ColumnBlock block = ColumnBlock.Flat(Storage, value, null, 0);
        block.Encoding = BlockEncoding.Constant;
        if (Storage != StorageType.Views) return block;
        Int128* view = lasting.RentPointer<Int128>(1);
        *view = NativeBinaryViewBuilder.View(Bytes, 0, 0);
        block.Values = view;
        block.Buffers = lasting.RentPointer<BytesBuffer>(1);
        *block.Buffers = new(value, Bytes.Length);
        block.BufferCount = 1;
        return block;
    }
}

/// <summary>
/// Where a pipeline ends in a column of lists (<see cref="LogicalPlan.Explode"/>), those of the register <paramref name="Lists"/>: the next
/// one takes, for each item of a row's list, the row's columns and, behind them, the item (where it reads it: <paramref name="Items"/>).
/// A list without items gives one row without an item where <paramref name="EmptyAsNull"/>, a null list where <paramref name="KeepNulls"/>,
/// else none. With <paramref name="Counts"/> the register holds a number for each row, and stands for the list of the numbers from 0 up to it
/// (<see cref="ScalarFunction.ListIndices"/>), which is never made.
/// </summary>
internal sealed record ExplodeEnd(int Lists, bool EmptyAsNull, bool KeepNulls, bool Items, bool Counts = false) : ManyEnd
{
    public override int[] Reads => [Lists];

    // (The item comes behind the row's columns, where it is read.)
    public override ManyEnd Taken(int[] made) => this with { Items = made.Contains(0) };
}

/// <summary>
/// Where a pipeline ends in rows made several times over (<see cref="LogicalPlan.Unpivot"/>): the next one takes each of its rows <paramref name="Times"/>
/// times, the row's columns and, behind them, those of <paramref name="Cells"/>, each with the value of another register every time.
/// </summary>
internal sealed record UnpivotEnd(int Times, UnpivotCells[] Cells) : ManyEnd
{
    public override int[] Reads => [.. Cells.SelectMany(static c => c.Registers).Distinct()];

    public override ManyEnd Taken(int[] made) => this with { Cells = [.. made.Select(c => Cells[c])] };
}

/// <summary>A column that <see cref="UnpivotEnd"/> makes: the register its value is in each time, and how all of them are stored.</summary>
internal sealed record UnpivotCells(int[] Registers, StorageType Storage);

/// <summary>What makes several rows of one at the end of a pipeline.</summary>
internal abstract record ManyEnd
{
    /// <summary>The registers it reads.</summary>
    public abstract int[] Reads { get; }

    /// <summary>The same where, of the columns it makes, only <paramref name="made"/> (their numbers, in order) are read.</summary>
    public abstract ManyEnd Taken(int[] made);
}

/// <summary>
/// A column a pipeline reads: its place among those of the source, the stage or the pipelines before it, its type, and the
/// register it goes to. <see cref="RowNumber"/> as the place: the numbers of the input's rows, from <paramref name="First"/> on.
/// </summary>
internal sealed record SourceColumn(int Ordinal, string Name, IArrowType Type, int Register, uint First = 0)
{
    public const int RowNumber = -1;

    /// <summary>The fields read of a source's structs, each a path of names down from the column, whose <see cref="Type"/> has them alone; null: the column whole.</summary>
    public string[][]? Fields { get; init; }
}

/// <summary>
/// The structs of a source, and those in its lists, of which a pipeline reads some fields alone: those are asked for, not the structs whole, and the steps
/// that read them find them at their places among these. A struct that goes on whole (to the result, the next pipeline, any other step) stays whole.
/// </summary>
internal static class StructFieldsRead
{
    public static Pipeline Narrowed(Pipeline pipeline)
    {
        if (pipeline.Source is not { ReadsFields: true } || !pipeline.Columns.Any(static c => c.Type is StructType or ListType { ValueDataType: StructType })) return pipeline;
        Dictionary<Step, Step> moved = [];
        SourceColumn[] columns = [.. pipeline.Columns.Select(column =>
        {
            if (column.Type is not (StructType or ListType)) return column;
            List<string[]> paths = [];
            Kept kept = Keep(column.Type, NeedOf(pipeline, column.Register), [], paths);
            if (kept.IsWhole) return column;
            Move(pipeline, column.Register, kept, moved);
            return column with { Type = kept.Type, Fields = [.. paths] };
        })];
        return columns.SequenceEqual(pipeline.Columns) ? pipeline : pipeline with { Columns = columns, Steps = [.. pipeline.Steps.Select(s => moved.GetValueOrDefault(s, s))] };
    }

    /// <summary>What is read of a register's values: all of them, or fields by their places, and of the items of lists; nothing of these: whether there is a value, and how many items.</summary>
    private sealed class Need
    {
        public bool Whole { get; set; }

        public SortedDictionary<int, Need> Fields { get; } = [];

        public Need? Items { get; set; }

        public Need With(Need other)
        {
            Whole |= other.Whole;
            foreach (var (place, need) in other.Fields)
            {
                if (Fields.TryGetValue(place, out Need? known)) known.With(need);
                else Fields.Add(place, need);
            }
            if (other.Items is { } items) Items = Items?.With(items) ?? items;
            return this;
        }
    }

    private static Need NeedOf(Pipeline pipeline, int register)
    {
        Need need = new() { Whole = pipeline.Output.Contains(register) || pipeline.Probe?.Reads.Contains(register) == true || pipeline.Many?.Reads.Contains(register) == true };
        foreach (Step step in pipeline.Steps)
        {
            if (need.Whole) break;
            if (!step.Reads.Contains(register)) continue;
            switch (step)
            {
                case StructFieldStep field:
                    Need of = new();
                    of.Fields.Add(field.Field, NeedOf(pipeline, field.Writes));
                    need.With(of);
                    break;
                case ItemsStep { OnlyReadsItems: true } items when items.Lists == register:
                    need.With(new() { Items = Item(items.Body) is { } item ? NeedOf(items.Body, item) : new() });
                    if (items.KeepsItems) need.With(NeedOf(pipeline, items.Writes));
                    break;
                case ListItemStep one when one.Lists == register:
                    need.With(new() { Items = NeedOf(pipeline, one.Writes) });
                    break;
                case ListLengthStep:
                    need.With(new() { Items = new() });
                    break;
                // (Whether a struct or a list is null any of its fields says.)
                case NestedNullStep:
                    break;
                default:
                    need.Whole = true;
                    break;
            }
        }
        return need;
    }

    /// <summary>The register of the item in a program that is run for each.</summary>
    private static int? Item(Pipeline body) => body.Columns.FirstOrDefault(static c => c.Ordinal == 0)?.Register;

    /// <summary>What is read of values of a type: the type they then are of, and what of the fields that are left (by their old places) with their new places, or of the items.</summary>
    private sealed record Kept(IArrowType Type, bool IsWhole, Dictionary<int, (int Place, Kept Kept)>? Fields = null, Kept? Items = null);

    /// <summary>What is read of values of <paramref name="type"/> that lie at <paramref name="path"/>; <paramref name="paths"/> takes the paths read.</summary>
    private static Kept Keep(IArrowType type, Need need, string[] path, List<string[]> paths)
    {
        Kept whole = new(type, true);
        if (!need.Whole && type is ListType { ValueDataType: StructType } lists)
        {
            Kept items = Keep(lists.ValueDataType, need.Items ?? new(), path, paths);
            return items.IsWhole ? whole : new(new ListType(new Field(lists.ValueField.Name, items.Type, lists.ValueField.IsNullable, lists.ValueField.Metadata)), false, Items: items);
        }
        // (A field by a name that two have is not to be asked for.)
        if (!need.Whole && type is StructType structs && structs.Fields.Select(static f => f.Name).Distinct(StringComparer.Ordinal).Count() == structs.Fields.Count
            && (need.Fields.Count > 0 ? need.Fields : Least(structs)) is { } read)
        {
            List<string[]> below = [];
            List<Field> fields = [];
            Dictionary<int, (int, Kept)> kept = [];
            foreach (var (place, of) in read)
            {
                Field field = structs.Fields[place];
                Kept one = Keep(field.DataType, of, [.. path, field.Name], below);
                kept.Add(place, (fields.Count, one));
                fields.Add(one.IsWhole ? field : new Field(field.Name, one.Type, field.IsNullable, field.Metadata));
            }
            if (fields.Count < structs.Fields.Count || kept.Values.Any(static k => !k.Item2.IsWhole))
            {
                paths.AddRange(below);
                return new(new StructType(fields), false, kept);
            }
        }
        paths.Add(path);
        return whole;
    }

    // The narrowest field, where nothing is read of a struct but that it is there; null where none has values of one width.
    private static SortedDictionary<int, Need>? Least(StructType structs) =>
        structs.Fields.Index().Where(static f => f.Item.DataType is FixedWidthType).OrderBy(static f => ((FixedWidthType)f.Item.DataType).BitWidth).Select(static f => (int?)f.Index).FirstOrDefault() is { } least
            ? new() { [least] = new Need { Whole = true } } : null;

    /// <summary>The steps that read a register's values, and what they take of them, over what is <paramref name="kept"/> of these.</summary>
    private static void Move(Pipeline pipeline, int register, Kept kept, Dictionary<Step, Step> moved)
    {
        if (kept.IsWhole) return;
        foreach (Step step in pipeline.Steps)
        {
            if (step is StructFieldStep field && field.Input == register)
            {
                var (place, below) = kept.Fields![field.Field];
                moved[step] = field.At(place);
                Move(pipeline, field.Writes, below, moved);
            }
            else if (step is ListItemStep one && one.Lists == register) Move(pipeline, one.Writes, kept.Items!, moved);
            else if (step is ItemsStep items && items.Lists == register)
            {
                if (items.KeepsItems) Move(pipeline, items.Writes, kept, moved);
                if (Item(items.Body) is not { } item) continue;
                Dictionary<Step, Step> within = [];
                Move(items.Body, item, kept.Items!, within);
                moved[step] = items.With(items.Body with
                {
                    Columns = [.. items.Body.Columns.Select(c => c.Ordinal == 0 ? c with { Type = kept.Items!.Type } : c)],
                    Steps = [.. items.Body.Steps.Select(s => within.GetValueOrDefault(s, s))],
                });
            }
        }
    }
}

/// <summary>
/// Steps of a <see cref="Stage"/> over one set of registers: its input's columns into registers, then the steps, then the
/// registers of what it gives. Immutable; each run has <see cref="Worker"/>s of its own.
/// </summary>
/// <param name="Source">The source its rows come from, if one.</param>
/// <param name="Reads">The stage whose rows it reads, or -1.</param>
/// <param name="Enters">Whether rows enter the stage here: from the source, the stage read, what an entry of its own makes of other stages' rows (<see cref="Entry"/>: a join merged, a grouping of rows as they come), or (with none of them) none at all. Else other pipelines give them.</param>
/// <param name="Next">The pipeline of the stage that takes its rows, by number; -1: they are at the stage's end.</param>
/// <param name="Columns">The columns read.</param>
/// <param name="Steps">What is done to each block of rows, in order.</param>
/// <param name="Output">The registers of the result's columns, or those the next pipeline or a <see cref="StageSink"/> takes.</param>
/// <param name="Literals">The literals of the steps, by number.</param>
/// <param name="Registers">How many registers there are.</param>
/// <param name="Predicates">How many predicate programs there are (each keeps a state per worker).</param>
/// <param name="Limits">The limits' starting counts, by number.</param>
/// <param name="Joins">How many joins it probes.</param>
/// <param name="Part">Which rows it reads of the stage; not all: it starts once every row that enters before it is done with.</param>
/// <param name="Probe">The join it ends in, whose rows the next pipeline takes; null: that one takes its own.</param>
internal sealed record Pipeline(
    IBatchSource? Source, int Reads, bool Enters, int Next, SourceColumn[] Columns, Step[] Steps, int[] Output, Literal[] Literals, int Registers, int Predicates,
    (long Skip, long Take)[] Limits, int Joins, BuildRows Part, JoinProbe? Probe)
{
    /// <summary>The rows it asks its source for, which applies this itself (over the source's columns); null: all.</summary>
    public ScalarExpr? Filter { get; init; }

    /// <summary>Whether the plan leans on the order the source says its rows come in: the source is opened to check it (<see cref="SourceRead.InOrder"/>).</summary>
    public bool InOrder { get; init; }

    /// <summary>Whether it reads its source from the last row to the first (<see cref="SourceRead.FromEnd"/>).</summary>
    public bool FromEnd { get; init; }

    /// <summary>What its rows come from where that is stages of its own, run as the rows are asked for: a join that merges two inputs in the order of its keys (<see cref="MergeJoin"/>), a grouping of rows that come group after group (<see cref="GroupedInput"/>), what is up to a limit with more behind it (<see cref="LimitedInput"/>), rows read from the end whose ties are turned back (<see cref="TurnedInput"/>); else null.</summary>
    public StageEntry? Entry { get; init; }

    /// <summary>What makes several rows of each at its end: the lists it ends in, each row going on once for each item of its own, or cells; null: the rows go on as they are, or by a join (<see cref="Probe"/>).</summary>
    public ManyEnd? Many { get; init; }

    /// <summary>The type of each register, where a step looks for rows of a join: what goes on behind that may have to be written to a file there (<see cref="SpilledJoin"/>). Else none.</summary>
    public IArrowType[] Types { get; init; } = [];

    /// <summary>The registers of <see cref="Output"/> whose lists the next pipeline takes by their rows alone, where a join or an explode ends this one (<see cref="Step.TakesReferred"/>).</summary>
    public bool[] Referred { get; init; } = [];

    /// <summary>
    /// Whether every step that reads the lists of a register takes them named by their rows (<see cref="Step.TakesReferred"/>), and so does the next pipeline where they go on to it.
    /// </summary>
    public bool TakesReferred(int register) =>
        Probe?.Reads.Contains(register) != true && Many?.Reads.Contains(register) != true
        && Steps.All(step => !step.Reads.Contains(register) || step.TakesReferred(register) || (step is SameStorageStep or ListOfSizeStep) && TakesReferred(step.Writes))
        && Output.Index().All(o => o.Item != register || o.Index < Referred.Length && Referred[o.Index]);

    /// <summary>Whether the rows that enter come as batches of Arrow arrays: a source's, or an entry's that gives such.</summary>
    public bool GivesBatches => Source is not null || Entry is BatchEntry;

    /// <summary>The columns a source gives, in the order it is asked for them: the numbers of its rows are none of them.</summary>
    public IEnumerable<SourceColumn> Given => Columns.Where(static c => c.Ordinal != SourceColumn.RowNumber);

    /// <summary>Where each column of <see cref="Output"/>, all of them the source's own, lies among those it gives (<see cref="Given"/>): a batch of the source, and its blocks, have it there.</summary>
    public int[] GivenAt()
    {
        int[] given = [.. Given.Select(static c => c.Register)];
        return [.. Output.Select(register => given.IndexOf(register))];
    }

    /// <summary>
    /// Which of the rows that would enter do, counted as they come: a limit that stood before any other step that leaves rows out. Whoever
    /// cuts the rows into runs for the threads leaves the others out, and no step counts. Null: all.
    /// </summary>
    public (long Skip, long Take)? Window { get; init; }

    /// <summary>The most rows it takes of what enters it: a limit stands before any other step that leaves rows out; null: no limit says so.</summary>
    public long? MostRows => (Window ?? (Steps.FirstOrDefault(static s => s is SelectingStep) as LimitStep)?.Start) is var (skip, take) && skip <= long.MaxValue - take ? skip + take : null;

    /// <summary>Whether a step counts rows, those of all threads in their order.</summary>
    public bool Counts => Steps.Any(static s => s is LimitStep);

    /// <summary>Whether it leaves some rows out.</summary>
    public bool Selects => Window is not null || Probe is not null || Many is not null || Part != BuildRows.All || Steps.Any(static s => s is SelectingStep);

    /// <summary>Whether it reads the one row of an aggregation and checks a count there: that is done whenever the plan runs, also when no one gets to see the row.</summary>
    public bool ChecksOneRow { get; init; }

    /// <summary>The stages whose tables it probes.</summary>
    public IEnumerable<int> Tables => Steps.OfType<JoinStep>().Select(static s => s.Table).Concat(Probe is null ? [] : [Probe.Table]);

    /// <summary>The stages whose tables must have rows for any of this pipeline's to go on.</summary>
    public IEnumerable<int> Needs => Steps.OfType<JoinStep>().Where(static s => s.NeedsMatch).Select(static s => s.Table).Concat(Probe is { KeepsUnmatched: false } ? [Probe.Table] : []);

    /// <summary>
    /// The pipeline with a step that fills each register of decimals of 128 bits that someone reads, by what it is named (the key in <paramref name="narrow"/>), from the one of 64 bits
    /// it is held in, before the first step that reads it. Where no one reads the latter a source gives the column in 128 bits: it is then no cheaper to come by in 64.
    /// </summary>
    private static Pipeline Widened(Pipeline whole, IReadOnlyDictionary<int, int> narrow)
    {
        HashSet<int> live = [.. whole.Output, .. whole.Probe?.Reads ?? [], .. whole.Many?.Reads ?? []];
        List<Step> steps = [];
        foreach (Step step in whole.Steps.Reverse())
        {
            if (step.Writes >= 0 && !live.Remove(step.Writes)) continue;
            live.UnionWith(step.Reads);
            steps.Add(step);
        }
        steps.Reverse();
        SourceColumn[] columns = [.. whole.Columns];
        foreach (int named in live.Where(narrow.ContainsKey).Order())
        {
            int held = narrow[named], at = System.Array.FindIndex(columns, c => c.Register == held);
            if (whole.Source is not null && !live.Contains(held) && at >= 0) columns[at] = columns[at] with { Register = named, Type = ArrowTypes.WithWideDecimals(columns[at].Type) };
            else steps.Insert(steps.FindIndex(s => s.Reads.Contains(named)) is >= 0 and var first ? first : steps.Count, new WidenStep(named, held));
        }
        return whole with { Steps = [.. steps], Columns = columns };
    }

    /// <summary>
    /// The pipeline without what the result does not need: steps whose register no one reads, source columns no step
    /// reads; and with each filter and limit told what comes after it. <paramref name="storageOf"/> says how a register's
    /// values are stored; <paramref name="gathers"/>, whether a <see cref="StageSink"/> takes the rows (all of them compacted); <paramref name="narrow"/>, by the registers that name
    /// columns of decimals those that hold them in 64 bits (<see cref="Widened"/>).
    /// </summary>
    public static Pipeline Pruned(Pipeline whole, Func<int, StorageType> storageOf, bool gathers, IReadOnlyDictionary<int, int>? narrow = null)
    {
        whole = Entered(whole);
        if (narrow is { Count: > 0 }) whole = Widened(whole, narrow);
        HashSet<int> live = [.. whole.Output, .. whole.Probe?.Reads ?? [], .. whole.Many?.Reads ?? []];
        List<Step> steps = [];
        NextUse next = NextUse.Result;
        PredicateProgram[] filters = []; // those that come before anything else is computed
        HashSet<int> looked = []; // the lists, maps and structs that a later step looks into, for the rows kept alone
        foreach (Step step in whole.Steps.Reverse())
        {
            if (step.Writes >= 0 && !live.Remove(step.Writes)) continue;
            if (step is SelectingStep selecting)
            {
                selecting.Live = [.. live.Order()];
                selecting.Next = next;
                selecting.Copies = Copies(live);
                selecting.Nested = live.Any(r => looked.Contains(r));
                // The last filter's rows are compacted anyway: before values are computed, where that is less to copy.
                selecting.CompactsAnyway = gathers && next == NextUse.Values && !steps.OfType<SelectingStep>().Any() && selecting.Copies <= Copies(whole.Output.Distinct());
                if (next == NextUse.Filter) selecting.Filters = filters;
                if (step is FilterStep filter)
                {
                    filters = next == NextUse.Filter ? [filter.Predicate, .. filters] : [filter.Predicate];
                    next = NextUse.Filter;
                }
                // A join looks only for the rows kept: nothing is gained by leaving the others out before it.
                else if (step is JoinStep) (filters, next) = ([], NextUse.Filter);
            }
            else if (step.Computes) next = NextUse.Values;
            if (step.TakesSelection) looked.UnionWith(step.Reads.Where(r => StorageTypes.IsNested(storageOf(r))));
            live.UnionWith(step.Reads);
            steps.Add(step);
        }
        steps.Reverse();
        Pipeline pruned = StructFieldsRead.Narrowed(whole with { Steps = [.. steps], Columns = [.. whole.Columns.Where(c => live.Contains(c.Register))] });
        return pruned with { Steps = [.. JsonReadStep.Together(pruned.Steps)] };

        // The limits before all other steps that leave rows out become the window of the rows that enter. (One that skips rows stays
        // where something is computed before it: that may fail, for the rows skipped too.)
        static Pipeline Entered(Pipeline all)
        {
            while (all.Enters && all.Part == BuildRows.All && System.Array.FindIndex(all.Steps, static s => s is SelectingStep) is >= 0 and var at
                   && all.Steps[at] is LimitStep { Start: var (skip, take) } && (skip == 0 || at == 0))
            {
                var (skipped, left) = all.Window ?? (0, long.MaxValue);
                all = all with
                {
                    Steps = [.. all.Steps.Where((_, s) => s != at)],
                    Window = (skip > long.MaxValue - skipped ? long.MaxValue : skipped + skip, Math.Min(Math.Max(0, left - skip), take)),
                };
            }
            return all;
        }

        double Copies(IEnumerable<int> registers) => registers.Sum(r => storageOf(r) is StorageType.Int128 or StorageType.Views ? 2.0 : 1);
    }
}
