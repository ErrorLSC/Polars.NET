using System.Numerics;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Buffers;

/// <summary>
/// The process's native memory for large buffers (Arrow column buffers, file ranges, decompressed pages): blocks
/// freed here are kept and handed out again instead of going back to the system allocator, which for large sizes
/// maps fresh pages every time (glibc beyond its mmap threshold, musl beyond about 128 KiB) — and every fresh page
/// costs a page fault on first touch. Blocks of 64 KiB to 1 GiB are kept by size class (four per doubling); a request
/// takes a kept block of its class, else of one of the next two (at most half as large again). The bytes kept follow
/// the bytes in use: at most the most in use lately (<see cref="RetainCap"/>), never beyond <see cref="RetainLimit"/>.
/// A timer, running only while blocks are kept, frees those that stayed unused through a whole tick (one second), so
/// an idle process gives the memory back within about two seconds. Smaller and larger blocks go straight to the
/// system allocator.
/// </summary>
/// <remarks>
/// Every block, pooled or not, starts with a 64-byte header holding its size class and usable size, so any pointer
/// from <see cref="Alloc"/> is freed with <see cref="Free"/> wherever it ends up. Pointers are 64-byte aligned.
/// Safe to use from any thread, finalizers included.
/// </remarks>
internal static unsafe class NativeMemoryPool
{
    public const int Alignment = 64;
    private const int Header = 64;
    private const long Unit = 16 * 1024;               // class sizes are (4..7) × Unit × 2^e: 64, 80, 96, 112, 128, 160 KiB, …
    private const long MinPooled = 4 * Unit;           // 64 KiB
    private const int Classes = 57;                    // the last is 1 GiB
    private const int Unpooled = -1;
    private const int Guarded = -2;                    // a block of its own mapping, ending at a guard page (fuzzing)
    private static readonly TimeSpan TickInterval = TimeSpan.FromSeconds(1);

    private static readonly object _lock = new();
    private static readonly List<nint>[] _free = [.. Enumerable.Range(0, Classes).Select(_ => new List<nint>())];
    private static readonly int[] _lowWater = new int[Classes]; // fewest blocks a class held since the last tick
    private static long _retained;
    private static long _live;       // bytes of pooled classes handed out and not freed yet
    private static long _peak;       // the most live bytes since the last tick
    private static long _recentPeak; // the peaks of the ticks before, halved every tick
    private static Timer? _timer;
    private static bool _ticking;

    /// <summary>
    /// The environment variable that sets <see cref="RetainLimit"/>: a size (<c>512MiB</c>, <c>2GiB</c>, <c>0</c> to keep
    /// nothing) or a share of the memory the process may use (<c>10%</c>).
    /// </summary>
    internal const string RetainVariable = "POLARS_NET_POOL_RETAIN";

    /// <summary>
    /// The most bytes ever kept in unused blocks, whatever the bytes in use: <see cref="RetainVariable"/> when set, else
    /// a quarter of the memory the process may use. A block freed beyond <see cref="RetainCap"/> goes back to the system.
    /// </summary>
    internal static long RetainLimit { get; set; } = DefaultRetainLimit(Environment.GetEnvironmentVariable(RetainVariable), GC.GetGCMemoryInfo().TotalAvailableMemoryBytes);

    /// <summary>The bytes that may be kept however few are in use (64 MiB), within <see cref="RetainLimit"/>.</summary>
    internal static long RetainFloor { get; set; } = 64L << 20;

    /// <summary>
    /// The <see cref="RetainLimit"/> a <see cref="RetainVariable"/> <paramref name="setting"/> gives a process that may use
    /// <paramref name="available"/> bytes (null, blank or unreadable: a quarter of them — the pool must not fail over a setting).
    /// </summary>
    internal static long DefaultRetainLimit(string? setting, long available) =>
        !string.IsNullOrWhiteSpace(setting) && ByteSizes.TryParseSizeOrShare(setting, available, out long bytes) ? bytes : available / 4;

    /// <summary>
    /// Whether blocks are handed out filled with 0xCC instead of whatever they held (fresh pages hold zeros): tests turn
    /// it on so that code reading memory it never wrote, or counting on zeros, fails instead of passing by luck.
    /// </summary>
    internal static bool Poison { get; set; }

    /// <summary>Whether the release timer runs (tests turn it off and call <see cref="Tick"/> themselves).</summary>
    internal static bool TimerEnabled { get; set; } = true;

    /// <summary>The bytes now kept in unused blocks.</summary>
    internal static long RetainedBytes
    {
        get
        {
            lock (_lock) return _retained;
        }
    }

    /// <summary>The bytes of pooled sizes now in use (handed out, not freed yet).</summary>
    internal static long LiveBytes
    {
        get
        {
            lock (_lock) return _live;
        }
    }

    /// <summary>
    /// The most bytes kept in unused blocks now: the most in use lately (since the last tick, or before it, halved
    /// every tick since), at least <see cref="RetainFloor"/>, at most <see cref="RetainLimit"/>: blocks kept beyond what
    /// was ever in use at once mostly wait unused for the tick that frees them.
    /// </summary>
    internal static long RetainCap
    {
        get
        {
            lock (_lock) return Cap();
        }
    }

    // Under the lock.
    private static long Cap() => Math.Min(RetainLimit, Math.Max(RetainFloor, Math.Max(_peak, _recentPeak)));

    /// <summary>A block of at least <paramref name="bytes"/> bytes, 64-byte aligned, contents undefined.</summary>
    public static byte* Alloc(long bytes)
    {
        NativeMemoryLedger.Ask(bytes);
        byte* p = AllocBlock(bytes);
        long usable = UsableSize(p);
        if (Poison) NativeMemory.Fill(p, (nuint)usable, 0xCC);
        NativeMemoryLedger.Allocated(usable);
        return p;
    }

    private static byte* AllocBlock(long bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        if (GuardedMemory.Enabled) return AllocGuarded(bytes);
        int c = ClassOf(bytes);
        if (c != Unpooled)
        {
            lock (_lock)
            {
                // The block freed last of the class, else of the next two (buffers that grow class by class leave the
                // smaller blocks behind). The block keeps its class: freed, it goes back there.
                for (int k = c, last = Math.Min(c + 2, Classes - 1); k <= last; k++)
                {
                    List<nint> free = _free[k];
                    if (free.Count == 0) continue;
                    nint block = free[^1];
                    free.RemoveAt(free.Count - 1);
                    _lowWater[k] = Math.Min(_lowWater[k], free.Count);
                    _retained -= ClassSize(k);
                    InUse(ClassSize(k));
                    return (byte*)block + Header;
                }
                InUse(ClassSize(c));
            }
        }
        long usable = c == Unpooled ? Math.Max(bytes, 8) : ClassSize(c);
        byte* p;
        try
        {
            p = Mapped(usable) ? OsPages.Alloc(MappedBytes(usable)) : (byte*)NativeMemory.AlignedAlloc((nuint)(usable + Header), Alignment);
        }
        catch when (c != Unpooled)
        {
            lock (_lock) _live -= usable;
            throw;
        }
        *(int*)p = c;
        *(long*)(p + 8) = usable;
        return p + Header;
    }

    /// <summary>A block that ends (within the alignment) at a guard page: writing or reading past its end faults.</summary>
    private static byte* AllocGuarded(long bytes)
    {
        long usable = (Math.Max(bytes, 8) + Alignment - 1) & ~(Alignment - 1);
        byte* p = GuardedMemory.Alloc(usable + Header, Alignment);
        *(int*)p = Guarded;
        *(long*)(p + 8) = usable;
        return p + Header;
    }

    /// <summary>The bytes the block at <paramref name="pointer"/> can hold (at least what was asked for).</summary>
    public static long UsableSize(void* pointer) => *(long*)((byte*)pointer - Header + 8);

    /// <summary>The same; 0 of no block.</summary>
    public static long HeldBy(void* pointer) => pointer == null ? 0 : UsableSize(pointer);

    /// <summary>Frees a block from <see cref="Alloc"/>: kept for reuse, or given back to the system. Null is ignored.</summary>
    public static void Free(void* pointer)
    {
        if (pointer == null) return;
        long usable = UsableSize(pointer);
        FreeBlock(pointer);
        NativeMemoryLedger.Freed(usable); // outside the lock: the ledger's listener may call out
    }

    private static void FreeBlock(void* pointer)
    {
        byte* block = (byte*)pointer - Header;
        int c = *(int*)block;
        if (c == Guarded)
        {
            GuardedMemory.Free(block, *(long*)(block + 8) + Header, Alignment);
            return;
        }
        if (c != Unpooled)
        {
            long size = ClassSize(c);
            lock (_lock)
            {
                _live -= size;
                if (_retained + size <= Cap())
                {
                    _free[c].Add((nint)block);
                    _retained += size;
                    if (!_ticking) StartTicking();
                    return;
                }
            }
        }
        Release(block);
    }

    // Under the lock: a block of a pooled class handed out.
    private static void InUse(long size)
    {
        _live += size;
        if (_live > _peak) _peak = _live;
    }

    /// <summary>
    /// Whether a block of <paramref name="usable"/> bytes is pages of its own (<see cref="OsPages"/>): every pooled size
    /// (and larger) where the system gives pages, so that freeing it gives the memory back; smaller blocks come from the C
    /// library's allocator.
    /// </summary>
    private static bool Mapped(long usable) => usable >= MinPooled && OsPages.Supported;

    /// <summary>The pages of a mapped block: the header and its usable bytes, rounded up.</summary>
    private static long MappedBytes(long usable) => OsPages.Round(usable + Header);

    /// <summary>Gives a block (from <see cref="AllocBlock"/>, not guarded) back to the system.</summary>
    private static void Release(byte* block)
    {
        long usable = *(long*)(block + 8);
        if (Mapped(usable)) OsPages.Free(block, MappedBytes(usable));
        else NativeMemory.AlignedFree(block);
    }

    /// <summary>Gives every kept block back to the system.</summary>
    internal static void Trim()
    {
        List<nint> released = [];
        lock (_lock)
        {
            foreach (List<nint> free in _free)
            {
                released.AddRange(free);
                free.Clear();
            }
            Array.Clear(_lowWater);
            _retained = 0;
            _peak = _live;
            _recentPeak = 0;
        }
        foreach (nint block in released) Release((byte*)block);
    }

    /// <summary>
    /// One tick of the timer: frees the blocks that stayed unused since the last tick (the oldest of each class, as
    /// many as the class never dropped below), carries the tick's peak of bytes in use over (halving the older ones),
    /// and stops the timer once nothing is kept (forgetting the older peaks: the blocks freed next follow the bytes in
    /// use from then on).
    /// </summary>
    internal static void Tick()
    {
        List<nint> released = [];
        lock (_lock)
        {
            for (int c = 0; c < Classes; c++)
            {
                List<nint> free = _free[c];
                int idle = Math.Min(_lowWater[c], free.Count);
                if (idle > 0)
                {
                    released.AddRange(free.GetRange(0, idle));
                    free.RemoveRange(0, idle);
                    _retained -= idle * ClassSize(c);
                }
                _lowWater[c] = free.Count;
            }
            _recentPeak = _retained == 0 ? 0 : Math.Max(_peak, _recentPeak / 2);
            _peak = _live;
            if (_retained == 0 && _ticking)
            {
                _ticking = false;
                _timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            }
        }
        foreach (nint block in released) Release((byte*)block);
    }

    // Under the lock.
    private static void StartTicking()
    {
        if (!TimerEnabled) return;
        _ticking = true;
        if (_timer is null)
        {
            // The timer captures no execution context (no async locals of whoever freed first).
            using (ExecutionContext.SuppressFlow()) _timer = new Timer(static _ => Tick(), null, TickInterval, TickInterval);
        }
        else _timer.Change(TickInterval, TickInterval);
    }

    /// <summary>The smallest class holding <paramref name="bytes"/>, or <see cref="Unpooled"/>.</summary>
    internal static int ClassOf(long bytes)
    {
        if (bytes < MinPooled || bytes > ClassSize(Classes - 1)) return Unpooled;
        long units = (bytes + Unit - 1) / Unit;                    // ≥ 4
        int e = BitOperations.Log2((ulong)units) - 2;              // units in [4·2^e, 8·2^e)
        long q = ((units + (1L << e) - 1) >> e) - 4;               // 0..4: the step within the doubling, rounded up
        return q == 4 ? (e + 1) * 4 : e * 4 + (int)q;
    }

    internal static long ClassSize(int c) => (4L + (c & 3)) * Unit << (c >> 2);
}
