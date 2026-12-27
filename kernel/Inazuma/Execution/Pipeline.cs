using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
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
internal sealed record ExplodeEnd(int Lists, bool EmptyAsNull, bool KeepNulls, bool Items, bool Counts = false);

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
/// The structs of a source of which a pipeline reads some fields alone: those are asked for, not the structs whole, and the steps that read them
/// find them at their places among these. A struct that goes on whole (to the result, the next pipeline, any other step) stays whole.
/// </summary>
internal static class StructFieldsRead
{
    public static Pipeline Narrowed(Pipeline pipeline)
    {
        if (pipeline.Source is not { ReadsFields: true } || !pipeline.Columns.Any(static c => c.Type is StructType)) return pipeline;
        HashSet<int> whole = [.. pipeline.Output, .. pipeline.Probe?.Keys ?? [], .. pipeline.Explode is { } explode ? (int[])[explode.Lists] : []];
        Dictionary<int, List<StructFieldStep>> fieldsOf = [];
        foreach (Step step in pipeline.Steps)
        {
            if (step is StructFieldStep field)
            {
                if (!fieldsOf.TryGetValue(field.Input, out List<StructFieldStep>? read)) fieldsOf.Add(field.Input, read = []);
                read.Add(field);
            }
            // (Whether a struct is null any of its fields says.)
            else if (step is not NestedNullStep) whole.UnionWith(step.Reads);
        }
        Dictionary<StructFieldStep, StructFieldStep> moved = [];
        SourceColumn[] columns = [.. pipeline.Columns.Select(column =>
        {
            List<string[]> paths = [];
            if (Read(column.Register, column.Type, [], paths) is not StructType type || ReferenceEquals(type, column.Type)) return column;
            return column with { Type = type, Fields = [.. paths] };
        })];
        return moved.Count == 0 && columns.SequenceEqual(pipeline.Columns)
            ? pipeline
            : pipeline with { Columns = columns, Steps = [.. pipeline.Steps.Select(s => s is StructFieldStep field && moved.TryGetValue(field, out StructFieldStep? now) ? now : s)] };

        // The type of what is read of the values of a register, `paths` told where they lie.
        IArrowType Read(int register, IArrowType type, string[] path, List<string[]> paths)
        {
            // (A field by a name that two have is not to be asked for.)
            if (type is not StructType structs || whole.Contains(register) || !fieldsOf.TryGetValue(register, out List<StructFieldStep>? steps)
                || structs.Fields.Select(static f => f.Name).Distinct(StringComparer.Ordinal).Count() < structs.Fields.Count)
            {
                paths.Add(path);
                return type;
            }
            List<Field> fields = [];
            bool same = true;
            foreach (IGrouping<int, StructFieldStep> read in steps.GroupBy(static s => s.Field).OrderBy(static g => g.Key))
            {
                Field field = structs.Fields[read.Key];
                string[] below = [.. path, field.Name];
                // Read twice (by its name and by its number, say), it is taken whole: the steps would have to agree on what they leave out.
                IArrowType kept = read.Count() == 1 ? Read(read.First().Writes, field.DataType, below, paths) : Whole();
                foreach (StructFieldStep step in read) moved[step] = step.At(fields.Count);
                same &= ReferenceEquals(kept, field.DataType);
                fields.Add(ReferenceEquals(kept, field.DataType) ? field : new Field(field.Name, kept, field.IsNullable, field.Metadata));

                IArrowType Whole()
                {
                    paths.Add(below);
                    return field.DataType;
                }
            }
            return same && fields.Count == structs.Fields.Count ? type : new StructType(fields);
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

    /// <summary>What its rows come from where that is stages of its own, run as the rows are asked for: a join that merges two inputs in the order of its keys (<see cref="MergeJoin"/>), a grouping of rows that come group after group (<see cref="GroupedInput"/>); else null.</summary>
    public StageEntry? Entry { get; init; }

    /// <summary>The lists it ends in, each row going on once for each item of its own; null: the rows go on as they are, or by a join (<see cref="Probe"/>).</summary>
    public ExplodeEnd? Explode { get; init; }

    /// <summary>The registers of <see cref="Output"/> whose lists the next pipeline takes by their rows alone, where a join or an explode ends this one (<see cref="Step.TakesReferred"/>).</summary>
    public bool[] Referred { get; init; } = [];

    /// <summary>
    /// Whether every step that reads the lists of a register takes them named by their rows (<see cref="Step.TakesReferred"/>), and so does the next pipeline where they go on to it.
    /// </summary>
    public bool TakesReferred(int register) =>
        Probe?.Keys.Contains(register) != true && Explode?.Lists != register
        && Steps.All(step => !step.Reads.Contains(register) || step.TakesReferred(register) || (step is SameStorageStep or ListOfSizeStep) && TakesReferred(step.Writes))
        && Output.Index().All(o => o.Item != register || o.Index < Referred.Length && Referred[o.Index]);

    /// <summary>The columns a source gives, in the order it is asked for them: the numbers of its rows are none of them.</summary>
    public IEnumerable<SourceColumn> Given => Columns.Where(static c => c.Ordinal != SourceColumn.RowNumber);

    /// <summary>Where each column of <see cref="Output"/>, all of them the source's own, lies among those it gives (<see cref="Given"/>): a batch of the source, and its blocks, have it there.</summary>
    public int[] GivenAt()
    {
        int[] given = [.. Given.Select(static c => c.Register)];
        return [.. Output.Select(register => given.IndexOf(register))];
    }

    /// <summary>Whether it leaves some rows out.</summary>
    public bool Selects => Probe is not null || Explode is not null || Part != BuildRows.All || Steps.Any(static s => s is SelectingStep);

    /// <summary>Whether it reads the one row of an aggregation and checks a count there: that is done whenever the plan runs, also when no one gets to see the row.</summary>
    public bool ChecksOneRow { get; init; }

    /// <summary>The stages whose tables it probes.</summary>
    public IEnumerable<int> Tables => Steps.OfType<JoinStep>().Select(static s => s.Table).Concat(Probe is null ? [] : [Probe.Table]);

    /// <summary>The stages whose tables must have rows for any of this pipeline's to go on.</summary>
    public IEnumerable<int> Needs => Steps.OfType<JoinStep>().Where(static s => s.NeedsMatch).Select(static s => s.Table).Concat(Probe is { KeepsUnmatched: false } ? [Probe.Table] : []);

    /// <summary>
    /// The pipeline without what the result does not need: steps whose register no one reads, source columns no step
    /// reads; and with each filter and limit told what comes after it. <paramref name="storageOf"/> says how a register's
    /// values are stored; <paramref name="gathers"/>, whether a <see cref="StageSink"/> takes the rows (all of them compacted).
    /// </summary>
    public static Pipeline Pruned(Pipeline whole, Func<int, StorageType> storageOf, bool gathers)
    {
        HashSet<int> live = [.. whole.Output, .. whole.Probe?.Keys ?? [], .. whole.Explode is { } exploded ? (int[])[exploded.Lists] : []];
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
        return StructFieldsRead.Narrowed(whole with { Steps = [.. steps], Columns = [.. whole.Columns.Where(c => live.Contains(c.Register))] });

        double Copies(IEnumerable<int> registers) => registers.Sum(r => storageOf(r) is StorageType.Int128 or StorageType.Views ? 2.0 : 1);
    }
}
