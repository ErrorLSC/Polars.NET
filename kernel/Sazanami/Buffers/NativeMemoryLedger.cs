namespace Kaminari.Sazanami.Buffers;

/// <summary>
/// How much native memory the process's data holds: every block of <see cref="NativeMemoryPool"/> handed out and not
/// freed yet, whatever its size (blocks the pool keeps unused for reuse are not counted). It knows no engine: an engine
/// that budgets memory (spilling to disk to make room) listens to it through <see cref="Listener"/>.
/// </summary>
/// <remarks>
/// The listener hears the bytes rise only at safe points, where the thread may block while the engine makes room:
/// before data is handed to an engine and before more is taken from one (<see cref="SafePoint"/>). It hears them fall
/// wherever memory is freed: any thread, finalizers and release callbacks included, so it must not block there. Either
/// way it is told only once the bytes moved <see cref="Granularity"/> or more from what it last said it accounts for.
/// </remarks>
internal static class NativeMemoryLedger
{
    /// <summary>The smallest move the listener is told of (4 MiB).</summary>
    public const long Granularity = 4L << 20;

    private static long _bytes;
    private static long _peak;
    private static long _heard; // the bytes the listener last said it accounts for

    /// <summary>The bytes held now.</summary>
    public static long Bytes => Volatile.Read(ref _bytes);

    /// <summary>The most bytes held at once since the process started or <see cref="ResetPeak"/>.</summary>
    public static long Peak => Volatile.Read(ref _peak);

    /// <summary>Starts the peak over from the bytes held now.</summary>
    public static void ResetPeak() => Volatile.Write(ref _peak, Bytes);

    /// <summary>Who hears the bytes move (an engine's memory accounting); set once, at startup.</summary>
    public static INativeMemoryListener? Listener { get; set; }

    /// <summary>The bytes the listener last said it accounts for (for tests).</summary>
    internal static long Heard => Volatile.Read(ref _heard);

    /// <summary>A block of <paramref name="bytes"/> was handed out.</summary>
    internal static void Allocated(long bytes)
    {
        long now = Interlocked.Add(ref _bytes, bytes);
        long peak = Volatile.Read(ref _peak);
        while (now > peak)
        {
            long seen = Interlocked.CompareExchange(ref _peak, now, peak);
            if (seen == peak) break;
            peak = seen;
        }
    }

    /// <summary>A block of <paramref name="bytes"/> was freed (on any thread, with no lock held).</summary>
    internal static void Freed(long bytes)
    {
        long now = Interlocked.Add(ref _bytes, -bytes);
        if (Listener is { } listener && Volatile.Read(ref _heard) - now >= Granularity) Volatile.Write(ref _heard, listener.Fell(now));
    }

    /// <summary>
    /// A safe point: the thread may block here while the listener makes room for the memory held now (an engine
    /// spilling its own data). Called before data is handed to an engine and before more is taken from one.
    /// </summary>
    public static void SafePoint()
    {
        if (Listener is not { } listener) return;
        long now = Bytes;
        if (now - Volatile.Read(ref _heard) >= Granularity) Volatile.Write(ref _heard, listener.Rose(now));
    }
}

/// <summary>Hears how much native memory the process's data holds (<see cref="NativeMemoryLedger"/>).</summary>
internal interface INativeMemoryListener
{
    /// <summary>
    /// The bytes rose to <paramref name="bytes"/>. Called at a safe point: may block (to make room). Returns the bytes
    /// the listener now accounts for. Must not throw.
    /// </summary>
    long Rose(long bytes);

    /// <summary>
    /// The bytes fell to <paramref name="bytes"/>. Called from any thread (finalizers and release callbacks included)
    /// with no lock held: must not block. Returns the bytes the listener now accounts for. Must not throw.
    /// </summary>
    long Fell(long bytes);
}
