using Kaminari.Sazanami.Buffers;

namespace Polars.NET.Core.Native;

/// <summary>
/// Mirrors the native memory Polars.NET's data holds (<see cref="NativeMemoryLedger"/>: buffers of the managed readers
/// and writers, frames built here) into the engine's out-of-core accounting, as memory reservations in chunks of
/// <see cref="NativeMemoryLedger.Granularity"/>. The engine counts only its own allocations: without the mirror, data
/// read here and handed to it zero-copy is invisible to its memory budget, and it never spills to make room for it.
/// </summary>
/// <remarks>
/// The mirror grows at the ledger's safe points only (before data is handed to the engine, before more is taken from
/// it): a reservation over the budget waits there while the engine spills. It shrinks wherever memory is freed.
/// </remarks>
internal sealed class EngineMemoryMirror : INativeMemoryListener
{
    private const ulong Chunk = (ulong)NativeMemoryLedger.Granularity;

    private static readonly EngineMemoryMirror Instance = new();

    /// <summary>Makes the mirror the ledger's listener (at startup).</summary>
    public static void Install() => NativeMemoryLedger.Listener ??= Instance;

    /// <summary>The bytes reserved in the engine for Polars.NET's memory now.</summary>
    public static long Reserved => (long)NativeBindings.pl_ooc_host_reserved();

    public long Rose(long bytes)
    {
        try
        {
            NativeBindings.pl_ooc_host_reach((ulong)Math.Max(0, bytes), Chunk, mayBlock: 1);
            // While the engine spilled to make room it may have let go of memory of ours it held: settle on what is held now.
            return Settle(NativeMemoryLedger.Bytes);
        }
        catch (Exception)
        {
            return bytes; // the ledger must go on (a library without the export): nothing is mirrored
        }
    }

    public long Fell(long bytes)
    {
        try
        {
            return Settle(bytes);
        }
        catch (Exception)
        {
            return bytes;
        }
    }

    private static long Settle(long bytes) => (long)NativeBindings.pl_ooc_host_reach((ulong)Math.Max(0, bytes), Chunk, mayBlock: 0);
}
