using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// The memory a run of a query may have before its sorts, groupings and joins write rows to a temporary file (<see cref="SpillFile"/>): a limit on what the whole process holds, for other queries
/// and rows kept in memory take of it too. A run has a part of the limit left to it in any case, where those hold nearly all of it or more: else each would write whatever it is given.
/// </summary>
internal sealed class QueryMemory
{
    /// <summary>
    /// The part of what the process may use that is the limit where none is named. (Measured under limits of 2, 4 and 8 GB on tables of 60 million rows sorted, grouped, joined and ranked: with half, two
    /// thirds and four fifths of it no run was ended by the system, and what had to be written took as long. In a container .NET counts three quarters of its memory as what the process may use.)
    /// </summary>
    public const double DefaultShare = 0.7;

    /// <summary>The part of the limit a run has whatever is held as it begins.</summary>
    private const int LeastShare = 4;

    /// <summary>
    /// The part of <see cref="End"/> that <see cref="Most"/> stays below it, where a limit is named that is as much as the process may use: threads see that there is no room once they hold what has none, and
    /// what makes some takes some. (A grouping of 16 threads was seen to pass a limit of 1 GB by 87 MB; with the two alike it failed.)
    /// </summary>
    private const int SlackShare = 8;

    /// <summary>The part of the memory of rows that writing them takes beside them, as they are parted and copied by all threads. (TPC-DS Q51 in 700 MB: 90 MB for 300 MB of them.)</summary>
    private const int WritingShare = 3;

    /// <summary>The part of it that rows held for one purpose are at least before they are written: a file of many small runs costs more than it saves.</summary>
    private const int RunShare = 64;

    private readonly long _filesAsTheyAre; // half of what the process may use beyond its limit: the system keeps files there, and the rest of what it keeps

    private readonly long _from; // tests: the bytes from which on rows are written, whatever else is held; 0: as the limit says

    /// <summary>The limit of every run that names none, in bytes; 0: <see cref="DefaultShare"/> of what the process may use.</summary>
    public static long ProcessLimit { get; set; }

    /// <summary>Where the files of every run go that names no place; null: <see cref="SpillFile.DefaultDirectory"/>.</summary>
    public static string? ProcessDirectory { get; set; }

    private long _leaving; // what the stage at hand reads and no later one does: gone once it has all its rows

    private QueryMemory(QueryMemory of, long leaving) => (_from, _leaving, End, Most, _filesAsTheyAre, Directory, Watch) = (of._from, leaving, of.End, of.Most, of._filesAsTheyAre, of.Directory, of.Watch);

    /// <summary>The same for a stage at whose end, before anything is made of the rows it holds, <paramref name="bytes"/> at least are given back that are held until then.</summary>
    public QueryMemory Leaving(long bytes) => new(this, Math.Max(0, bytes));

    /// <summary>They are given back: no more room is to come, for none of those that go on with this (what a stage makes of its rows at the end may be stages again).</summary>
    public void Left() => Volatile.Write(ref _leaving, 0);

    private QueryMemory(EngineOptions options)
    {
        _from = options.SpillFrom;
        Watch = options.Spills;
        Directory = options.SpillDirectory ?? ProcessDirectory ?? SpillFile.DefaultDirectory;
        long limit = options.MemoryLimit > 0 ? options.MemoryLimit : ProcessLimit > 0 ? ProcessLimit : (long)(GC.GetGCMemoryInfo().TotalAvailableMemoryBytes * DefaultShare);
        // (Memory kept unused is not held: it is given back as soon as there is no room.)
        long held = Used(), all = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
        long most = Math.Max(limit, held + limit / LeastShare);
        // (.NET counts three quarters of a machine's or a container's memory as what a process may use: the rest is room for what no one counts.)
        End = Math.Max(most, Math.Max(all, held + all / 4));
        // (Where a good part of the room a run has is held by others, no more than half of it is kept free.)
        Most = Math.Min(most, End - Math.Min(End / SlackShare, (most - held) / 2));
        _filesAsTheyAre = _from > 0 ? 4 * _from : Math.Max(0, all - Most) / 2;
    }

    /// <summary>The bytes of data in memory at which the run is ended with an error of ours, before the system ends the process: most of what that may use, whatever the limit. What cannot be written to a file is held up to there.</summary>
    public long End { get; }

    /// <summary>The same for what is known to be small beside it and gone soon, as what rows are written to a file with, or a lot of them read back: the run may hold all it may by then.</summary>
    public long EndOfLots => End + End / 8;

    /// <summary>What a run with these options begins with; null: it writes no rows (a round of a recursion, whose rows are bounded otherwise: <see cref="EngineOptions.MostHeld"/>).</summary>
    public static QueryMemory? Of(EngineOptions options) => options.MostHeld > 0 || options.MemoryLimit < 0 ? null : new(options);

    /// <summary>The bytes the process may hold.</summary>
    public long Most { get; }

    /// <summary>Where the files go.</summary>
    public string Directory { get; }

    /// <summary>Told what is written, for tests.</summary>
    public SpillWatch? Watch { get; }

    /// <summary>What the process holds: its data, the memory kept for more of them, and the managed heap.</summary>
    public static long Held() => Used() + NativeMemoryPool.RetainedBytes;

    /// <summary>The same without the memory kept for more data.</summary>
    public static long Used() => NativeMemoryLedger.Bytes + GC.GetTotalMemory(forceFullCollection: false);

    /// <summary>
    /// Whether rows of <paramref name="own"/> bytes, held for one purpose, are to be written now: what is made of them at the end takes <paramref name="more"/> times as much beside them, and there is no
    /// room for that. (Memory kept unused is given back first.) Where that is <paramref name="last"/>, made once the stage has read all it reads, what is given back then (<see cref="Leaving"/>) is room for it.
    /// </summary>
    public bool IsFull(long own, double more, bool last = false)
    {
        if (_from > 0) return own >= _from;
        if (own < Most / RunShare) return false;
        long needed = (long)(own * more);
        // (Not all of it: if the rows are to be written after all, that takes room while what leaves is still there.)
        if (last) needed = Math.Max(Math.Min(needed, own / WritingShare), needed - Volatile.Read(ref _leaving));
        if (Most - Held() >= needed) return false;
        if (NativeMemoryPool.RetainedBytes < Most / RunShare) return true;
        NativeMemoryPool.Trim();
        return Most - Held() < needed;
    }

    /// <summary>The bytes that may still be taken: memory kept unused is free for it.</summary>
    public long Room => _from > 0 ? Most : Math.Max(0, Most - Held() + NativeMemoryPool.RetainedBytes);

    /// <summary>The bytes after which rows held are looked at again (<see cref="IsFull"/>).</summary>
    public long LookEvery => _from > 0 ? 1 : Math.Max(1, Most / RunShare / 4);

    /// <summary>The rows of a piece where one thread gathers them all: whole pieces are written.</summary>
    public int PieceRows => _from > 0 ? 128 : 65536;

    /// <summary>The bytes of rows read back at a time to work on them all together, by <paramref name="lanes"/> threads each some of their own, where what is made of them takes <paramref name="times"/> as much as they do.</summary>
    /// <remarks>Never more than a gigabyte: of rows of 16 bytes and more no column then passes what a buffer holds.</remarks>
    public long Lot(double times, int lanes = 1) => _from > 0 ? Math.Max(1, _from / 2) : (long)Math.Clamp(Most / (2 * times * lanes), 1 << 20, 1 << 30);

    /// <summary>A new file.</summary>
    public SpillFile NewFile()
    {
        SpillFile file = new(Directory, _filesAsTheyAre);
        if (Watch is { } watch) Interlocked.Increment(ref watch.Files);
        return file;
    }
}

/// <summary>What the runs with the options it is of wrote to temporary files: for tests.</summary>
internal sealed class SpillWatch
{
    /// <summary>The files, and the runs of rows written to them by sorts, groupings, joins (both sides; also windows) and of rows kept as they are.</summary>
    public long Files, Sorted, Grouped, Joined, Kept;

    /// <summary>The rows groupings wrote.</summary>
    public long GroupedRows;

    /// <summary>The joins of one partition whose build side was taken apart: most of its rows had one key.</summary>
    public long Apart;

    /// <summary>The windows, over all rows or of partitions without room, that were gone through in their order.</summary>
    public long Walked;

    /// <summary>The joins with some partitions of their build side in memory as the rows that probe came.</summary>
    public long Resident;
}
