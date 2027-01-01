using Kaminari.Inazuma.Execution;

namespace Kaminari.Inazuma;

/// <summary>
/// How the engine works through the rows: never what it gives, but where joins are merged and groups made as the rows come (<paramref name="Merge"/>
/// and <paramref name="Group"/>: what the engine does wherever it can, unless refused): there a table's declared order that is wrong and
/// trusted changes the rows, sums of floating values may differ in their last bits, and a query that fails may have given rows before.
/// </summary>
/// <param name="BlockRows">
/// The rows of a block (a multiple of 64). What a thread computes must stay in its share of the cache: with a thread per
/// processor TPC-H's Q1 took three times as long with 8K rows as with 2K. One thread alone is up to a tenth faster from 4K on.
/// </param>
/// <param name="CompactBelow">
/// The share of a block's rows a filter keeps at or below which they are compacted before values are computed from them;
/// above it the block goes on whole, with the rows kept as a selection, as it does when they go to the result (which
/// takes the rows kept as it copies them).
/// </param>
/// <param name="CompactNestedBelow">
/// The same share where a step to come looks into lists, maps or structs (a map's value of a key, a list's item, two of
/// them compared): compacting copies their items, and such a step works on the rows kept alone, so the block goes on
/// whole from an eighth of its rows on (measured on maps looked up behind a filter: from half the rows on compacting
/// first took 1.3 to 4 times as long; at a tenth it was 1.2 times faster on maps of 8 entries and 1.3 to 1.7 times
/// slower on maps of 64). Not measured, and left as it was: such columns only carried, beside other steps.
/// </param>
/// <param name="CompactBeforeFilter">
/// The same share when another filter comes next; null: by what the filters to come cost against copying the columns
/// read later (a comparison of numbers is cheaper than any copy, a search in strings dearer than most).
/// </param>
/// <param name="BatchRows">
/// The rows a result batch is gathered up to. A piece one thread made whole is a batch as it is from half as many on, and so is a
/// piece of the source handed on (<see cref="PassRows"/>); what was gathered before such a piece is a batch of its own, however short.
/// </param>
/// <param name="Threads">The threads at work at once, the caller's among them; 0: one per processor. The source's own are not counted, and each side of a join that merges its inputs, the pairing of that join, the input of a grouping done as the rows come, and that grouping itself work with as many of their own.</param>
/// <param name="MorselRows">The rows a thread takes at a time (whole blocks; fewer at the end of a source's batch).</param>
/// <param name="MorselItems">
/// The items of the lists (the entries of the maps) a thread takes at a time, where a step on the way of the rows looks into them: a
/// morsel ends before its rows would hold more, unless one row does, and where morsels of few rows are put together it counts as the same
/// share of their rows as its items are of these (measured with lists of 1000 items on 16 threads: four times as many took up to a quarter longer,
/// morsels cut by their rows alone two to four times as long; lists of 100 items were as fast with any number).
/// </param>
/// <param name="RowsApart">The groups in a thread's table before it is put aside, to be merged with the others by partitions, and another one begun.</param>
/// <param name="MostApart">The groups in tables put aside before those are merged, not only at the end.</param>
/// <param name="Build">The side of a join that is built, where either may be (the left one is at least read first where only its order is in the way); null: the one estimated to have fewer rows.</param>
/// <param name="KeyTestRows">
/// The rows a source has at least to be handed the tests of the joins on the way of its rows (<c>IRowTest</c>: it then decodes the key
/// columns first, or after those of its filter, and the others for the rows a join has a match for). A source of fewer rows is read in
/// fewer pieces with a test than without one, and has little to leave out: tables of up to 300K rows took longer on 16 threads, those
/// from 800K on less.
/// </param>
/// <param name="PassRows">
/// The rows a piece of a source's batch has at least to be handed on to the result as it is, sharing the source's memory, where the
/// result is columns of the source and nothing else: the result's batches are then the source's, cut at <see cref="MorselRows"/>.
/// Fewer rows are copied and put together, so that a source of small batches does not give a result of as many. The same of a
/// morsel a filter kept every row of, and of what a thread made of a morsel for a join that merges its sides or a grouping done
/// as the rows come (a batch of that input as it is from so many rows on). Never more than half of <see cref="BatchRows"/>: a
/// piece of that many rows is a batch as it is anyway.
/// </param>
/// <param name="Merge">
/// Whether a join of two inputs whose rows come in the order of its keys is done by merging them (<c>MergedRows</c>): neither side is
/// held; the threads pair the rows of a left batch each, with the right batches they can have a match in (<see cref="MergeAhead"/>),
/// and one alone where those hold too much. Null or true: wherever a join can be, whatever the rows of its tables (few or many, of
/// any keys: a join that would be faster hashed is merged all the same, for what it does not hold), as-of joins of sides in the order of their <c>on</c> key too (<c>MergedNearest</c>), but for very many keys behind it; false: never, every join is
/// hashed. Of two sides in opposite orders of the keys one is read from its end. Unless it and <paramref name="Group"/> are both false, a sort of rows that then come in its order is left out, and one of rows stored
/// in it the other way round is a read from their end (the source that order rests on is leaned on). It changes the rows only where a source's declared order is wrong and trusted (as a table's is
/// unless it says otherwise: <see cref="DeclaredOrder"/>); where such a source has its order checked (<see cref="DeclaredOrder.Check"/>),
/// the query fails instead, and one given to be ignored (<see cref="DeclaredOrder.Ignore"/>) says no order to merge by.
/// </param>
/// <param name="Group">
/// Whether a grouping of rows that come group after group (in an order its keys lead) is done as they come (<c>GroupedRows</c>): the
/// groups are handed on some at a time, in the order of the rows, and neither the rows nor all the groups are held: the threads
/// group the rows of a batch each, cut where a group ends (<see cref="GroupAhead"/>), and one alone the rows of a group that goes on
/// over many batches. Null or true: wherever a grouping can be, whatever the rows of its table; false: never, all the groups are made
/// first. Unless it and <paramref name="Merge"/> are both false, a sort of rows that then come in its order is left out. Like <paramref name="Merge"/> it changes the rows only where a source's
/// declared order is wrong and trusted (a group may then come more than once); besides, a sum of floating values is added up in
/// another order (its last bits may differ), and a query that fails may have given rows before: groups are given as they are done.
/// </param>
/// <param name="GroupRows">
/// The groups a lot of such a grouping holds before it is handed on, where the next group ends (long strings and the values of a
/// distinct count are counted as the tables put aside count them): with a block's rows more, the most one lot holds. A lot also ends
/// where the rows a thread groups at a time do, so many are smaller.
/// </param>
/// <param name="RunRows">
/// The rows a group of such a grouping has at least, on average over a block, for the block to be cut where its groups start: each
/// group's aggregates are then made of its values at once instead of row by row. Cutting costs about what 64 rows added one by one
/// do (measured with three aggregates), and from twice that on it is never the slower way.
/// </param>
/// <param name="GroupAhead">
/// The items of such a grouping at work or done ahead of its reader: an item is the rows of a batch of the input from where the item
/// before ended, with the first rows of the next that go on with its last group, grouped by one thread; its batches and its lots of
/// groups are held until they are read, so this many times a batch and its groups are, at most, and no more than
/// <see cref="AheadBytes"/> allows. 0: one for each of
/// <see cref="Threads"/>, and none at all with one thread, which then groups batch by batch and holds two batches (given a number, one
/// thread groups that many items ahead itself). Where the rows not cut off yet are twice <see cref="MorselRows"/> or more and the next
/// batch goes on with their last group whole, they are no item: one thread groups them and that group, holding no more of it than a batch.
/// </param>
/// <param name="MergeAhead">
/// The items of a join that merges its sides at work or done ahead of its reader: an item is a batch of the left side with the
/// batches of the right side its rows can have a match in (those from the first that does not end before its first row to the first
/// that ends after its last one), paired by one thread. 0: one for each of <see cref="Threads"/>, and none at all with one thread,
/// which then pairs as it reads (given a number, one thread pairs that many items ahead itself). A left batch whose right batches
/// hold more than <see cref="AheadBytes"/> before one ends after it, or meets right batches that go on with one key from the batch
/// before them to their end and hold more than one thread's share of those bytes, is no item: one thread pairs it, reading the right
/// side on as it goes.
/// </param>
/// <param name="RunPairs">
/// The pairs the rows of one key make in a join that merges its sides, many left rows with many right ones, from which they are not
/// written: the reader has them as so many left rows by so many right rows, and its threads take the columns of each part of them
/// (a key of 3000 rows on both sides is nine million pairs: written by one thread they are what all others wait for). Fewer pairs,
/// and those of right rows fewer than sixteen a key, are written as ever. 0: all are written.
/// </param>
/// <param name="AheadBytes">
/// The bytes held ahead of the reader of a join that merges its sides, or of a grouping done as the rows come, by all its threads:
/// the batches read of the inputs while anyone holds them, the pairs made of them, the groups made. Counted as they are taken and
/// let go, about (the rows of a batch as a copy of them would take, also where they lie in memory another holds; strings by a sample
/// of their lengths; groups as the tables put aside count them: more than they take where their keys and values are few bytes), and
/// not what the inputs' own streams hold ahead of them: each of those has a quarter as many bytes more, counted apart, for the rows
/// its threads made that the join or grouping has not read yet (where an input is more than a table read as it is). Looked at before another item is begun: none is while more is held, but for the one the reader waits for. So the item begun last may make what is held
/// exceed it: by its batches and its pairs or groups, and by the rows of one key it copies together, which hold no more than a
/// thread's share of it and a batch. Whatever the threads: an item of a grouping with a group a row holds some 10 MB, so that four
/// threads need 40 MB to work side by side, and sixteen work no faster with more than 64 MB (measured; with less they wait in turn).
/// </param>
internal sealed record EngineOptions(int BlockRows = 2048, double CompactBelow = 0.75, double? CompactBeforeFilter = null, int BatchRows = 65536, int Threads = 0,
    int MorselRows = 65536, int RowsApart = 16384, int MostApart = 1 << 21, JoinSide? Build = null, long KeyTestRows = 500_000, int PassRows = 8192, bool? Merge = null, bool? Group = null, int GroupRows = 65536, int RunRows = 128, int GroupAhead = 0, int MergeAhead = 0, long AheadBytes = 64 << 20, int RunPairs = 16384, double CompactNestedBelow = 0.125, int MorselItems = 1 << 18)
{
    /// <summary>Whether the first few rows of a table by some columns are found by these alone where that costs less, and the other columns read of these rows (<see cref="Binding.LateColumns"/>).</summary>
    public bool LateColumns { get; init; } = true;

    /// <summary>Whether a query is compiled for a text of its plan (<see cref="CompiledQuery.Explain"/>).</summary>
    public bool Explains { get; init; }

    /// <summary>Told what the groupings done as the rows come do; for tests.</summary>
    public GroupingWatch? Watch { get; init; }

    /// <summary>Told what the threads of the stages are given; for tests.</summary>
    public WorkWatch? Work { get; init; }

    /// <summary>Told what the joins that merge their sides do; for tests.</summary>
    public MergingWatch? Merging { get; init; }

    /// <summary>The bytes the items of a column of lists take at most in a batch of the result or of a stage's rows, which ends before it would hold more; less than a buffer holds: for tests.</summary>
    public long ItemBytes { get; init; } = Kaminari.Sazanami.Blocks.BlockAppender.MostItemBytes;

    /// <summary>
    /// The rows a source has at least for each key of a join it is given one by one. A key goes through a list, a filter and the file's statistics as an object of its own, about
    /// two microseconds in all: the time a file's reader takes for some 300 rows of two columns of numbers (TPC-DS Q45: 3600 keys of the customers, 144 000 rows in all, 10 ms against 2).
    /// </summary>
    public int KeyRows { get; init; } = 256;

    /// <summary>The items in the lists of a piece from which on it is handed on as it is, however few its rows are (<see cref="PassRows"/>): so many are no less to copy.</summary>
    public int PassItems => Math.Max(1, MorselItems / 4);

    /// <summary>
    /// The most bytes the process's data (<see cref="Kaminari.Sazanami.Buffers.NativeMemoryLedger"/>) may hold while threads work on rows with these: a block of rows looks at it, and so does each
    /// larger piece of memory asked for, which then fails with a <see cref="Kaminari.Sazanami.Buffers.MemoryLimitException"/>. 0: no one looks.
    /// </summary>
    public long MostHeld { get; init; }

    /// <summary>
    /// The bytes the process may hold before the sorts, groupings and joins of a run write rows to temporary files (<see cref="QueryMemory"/>); 0: what the process allows its queries
    /// (<see cref="QueryMemory.ProcessLimit"/>); below 0: nothing is ever written.
    /// </summary>
    public long MemoryLimit { get; init; }

    /// <summary>Where those files go; null: where the process has them.</summary>
    public string? SpillDirectory { get; init; }

    /// <summary>The bytes from which on rows held for one purpose are written, whatever else is held: for tests. 0: as the limit says.</summary>
    public long SpillFrom { get; init; }

    /// <summary>Told what is written; for tests.</summary>
    public SpillWatch? Spills { get; init; }

    /// <summary>The memory of the run at hand, all its stages'; null: it writes nothing.</summary>
    public QueryMemory? Memory { get; init; }

    /// <summary>Whether whoever reads the rows of the stages run with these may stop long before their end (<see cref="SourceRead.MayEnd"/>): a limit counts them further on, in the stages those are the input of.</summary>
    public bool MayEnd { get; init; }

    /// <summary>The time a plan that reads the clock is compiled as of; null: that of its compiling.</summary>
    public DateTimeOffset? Now { get; init; }

    /// <summary><see cref="Threads"/>, counted.</summary>
    public int Workers => Threads == 0 ? Environment.ProcessorCount : Threads;

    public static EngineOptions Default { get; } = new();
}

/// <summary>What the threads of the stages were given, in all the runs with the options it is of: for tests.</summary>
internal sealed class WorkWatch
{
    /// <summary>The items of work given to the threads: a morsel, or several of few rows together.</summary>
    public long Items;

    /// <summary>The morsels in them.</summary>
    public long Morsels;

    /// <summary>The most rows an item had, and the most morsels.</summary>
    public long MostRows, MostMorsels;

    /// <summary>Called as an item is begun, by the thread that works on it, with the number of its first morsel.</summary>
    public Action<long>? Begins { get; init; }
}

/// <summary>What groupings done as the rows come did, in all their runs with the options it is of: for tests, which also may look in as an item is begun.</summary>
internal sealed class GroupingWatch
{
    /// <summary>The items forked: rows cut off where a group ends, grouped by any thread.</summary>
    public long Items;

    /// <summary>The times a group was too long for an item, and the reading thread grouped it alone.</summary>
    public long Alone;

    /// <summary>Called as an item is begun, by the thread that groups it.</summary>
    public Action? Item { get; init; }

    /// <summary>The bytes held ahead, as the grouping begun last counts them: none once its rows and groups are let go of.</summary>
    public Kaminari.Sazanami.Concurrency.ByteBudget? Bytes;

    /// <summary>The batches read whose keys were not all read by the addresses of their buffers (<c>MergeKeys.ByAddress</c>): some through its array, a call a value, as the kinds without such a read always are (booleans, wide decimals, dictionaries).</summary>
    public long ThroughArrays;

    /// <summary>What the stream of its input holds ahead of it, in a count of its own (<c>ResultStream.Ahead</c>).</summary>
    public Kaminari.Sazanami.Concurrency.ByteBudget? Input;
}

/// <summary>What joins that merge their sides did, in all their runs with the options it is of: for tests, which also may look in as an item is begun.</summary>
internal sealed class MergingWatch
{
    /// <summary>The items forked: a left batch and the right batches its rows can have a match in, paired by any thread.</summary>
    public long Items;

    /// <summary>The times a left batch was no item (its right batches hold too much, or one key fills one of them), and the reading thread began to pair alone.</summary>
    public long Alone;

    /// <summary>The times the last rows of the keys of an as-of join were copied together, the batches they lay in holding too much.</summary>
    public long Together;

    /// <summary>The items that wrote as many pairs as they may ahead, and were gone on with as their pairs were read.</summary>
    public long Continued;

    /// <summary>The times the rows of one key were handed on as left rows by right rows, their pairs not written (<see cref="EngineOptions.RunPairs"/>).</summary>
    public long Runs;

    /// <summary>Called as an item is begun, by the thread that pairs it.</summary>
    public Action? Item { get; init; }

    /// <summary>The bytes held ahead, as the join begun last counts them: none once its batches and pairs are let go of.</summary>
    public Kaminari.Sazanami.Concurrency.ByteBudget? Bytes;

    /// <summary>The batches read whose keys were not all read by the addresses of their buffers (<c>MergeKeys.ByAddress</c>): some through its array, a call a value, as the kinds without such a read always are (booleans, wide decimals, dictionaries).</summary>
    public long ThroughArrays;

    /// <summary>What the streams of its sides hold ahead of it, each in a count of its own (<c>ResultStream.Ahead</c>).</summary>
    public Kaminari.Sazanami.Concurrency.ByteBudget? Left, Right;
}

/// <summary>A side of a join.</summary>
internal enum JoinSide
{
    Left,
    Right,
}
