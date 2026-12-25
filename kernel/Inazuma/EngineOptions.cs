namespace Kaminari.Inazuma;

/// <summary>How the engine works through the rows: never what it gives, but for <paramref name="Merge"/> and <paramref name="Group"/> where a table's declared order is wrong, in the last bits of sums of floating values, and in the rows given before a failure.</summary>
/// <param name="BlockRows">
/// The rows of a block (a multiple of 64). What a thread computes must stay in its share of the cache: with a thread per
/// processor TPC-H's Q1 took three times as long with 8K rows as with 2K. One thread alone is up to a tenth faster from 4K on.
/// </param>
/// <param name="CompactBelow">
/// The share of a block's rows a filter keeps at or below which they are compacted before values are computed from them;
/// above it the block goes on whole, with the rows kept as a selection, as it does when they go to the result (which
/// takes the rows kept as it copies them).
/// </param>
/// <param name="CompactBeforeFilter">
/// The same share when another filter comes next; null: by what the filters to come cost against copying the columns
/// read later (a comparison of numbers is cheaper than any copy, a search in strings dearer than most).
/// </param>
/// <param name="BatchRows">
/// The rows a result batch is gathered up to. A piece one thread made whole is a batch as it is from half as many on, and so is a
/// piece of the source handed on (<see cref="PassRows"/>); what was gathered before such a piece is a batch of its own, however short.
/// </param>
/// <param name="Threads">The threads at work at once, the caller's among them; 0: one per processor. The source's own are not counted, and each side of a join that merges its inputs, the input of a grouping done as the rows come, and that grouping itself work with as many of their own.</param>
/// <param name="MorselRows">The rows a thread takes at a time (whole blocks; fewer at the end of a source's batch).</param>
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
/// Fewer rows are copied and put together, so that a source of small batches does not give a result of as many.
/// </param>
/// <param name="Merge">
/// Whether a join of two inputs whose rows come in the order of its keys is done by merging them (<c>MergedRows</c>): neither side is
/// held, but one thread alone pairs the rows. True: wherever a join can be; false or null: never (no rule chooses yet). With it or
/// <paramref name="Group"/> a sort of rows that then come in its order is left out (the source that order rests on is leaned on). It changes
/// the rows only where a source's declared order is wrong and trusted; where such a source has its order checked (<see cref="DeclaredOrder.Check"/>), the query fails instead.
/// </param>
/// <param name="Group">
/// Whether a grouping of rows that come group after group (in an order its keys lead) is done as they come (<c>GroupedRows</c>): the
/// groups are handed on some at a time, in the order of the rows, and neither the rows nor all the groups are held: the threads
/// group the rows of a batch each, cut where a group ends (<see cref="GroupAhead"/>), and one alone the rows of a group that goes on
/// over many batches. True: wherever a grouping can be; false or null: never (no rule chooses yet). With it or <paramref name="Merge"/>
/// a sort of rows that then come in its order is left out. Like <paramref name="Merge"/> it changes the rows only where a source's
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
/// groups are held until they are read, so this many times a batch and its groups are, at most. 0: one for each of
/// <see cref="Threads"/>, and none at all with one thread, which then groups batch by batch and holds two batches (given a number, one
/// thread groups that many items ahead itself). Where the rows not cut off yet are twice <see cref="MorselRows"/> or more and the next
/// batch goes on with their last group whole, they are no item: one thread groups them and that group, holding no more of it than a batch.
/// </param>
internal sealed record EngineOptions(int BlockRows = 2048, double CompactBelow = 0.75, double? CompactBeforeFilter = null, int BatchRows = 65536, int Threads = 0,
    int MorselRows = 65536, int RowsApart = 16384, int MostApart = 1 << 21, JoinSide? Build = null, long KeyTestRows = 500_000, int PassRows = 8192, bool? Merge = null, bool? Group = null, int GroupRows = 65536, int RunRows = 128, int GroupAhead = 0)
{
    /// <summary>Told what the groupings done as the rows come do; for tests.</summary>
    public GroupingWatch? Watch { get; init; }

    /// <summary><see cref="Threads"/>, counted.</summary>
    public int Workers => Threads == 0 ? Environment.ProcessorCount : Threads;

    public static EngineOptions Default { get; } = new();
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
}

/// <summary>A side of a join.</summary>
internal enum JoinSide
{
    Left,
    Right,
}
