using Kaminari.Sazanami.Buffers;

namespace Polars.Config.Tests;

/// <summary>
/// <see cref="NativeScratch{T}"/> is what scratch of objects made often (a Parquet leaf reader per column chunk) is kept
/// in so that it costs no managed memory: growing, reserving and freeing allocate nothing on the managed heap. The leak
/// check's record is turned off for the count (it allocates): process-wide, so serial.
/// </summary>
public class NativeScratchMemoryTests
{
    [Fact]
    public void Scratch_AllocatesNothingManaged()
    {
        bool tracked = NativeLeakTracking.Enabled;
        NativeLeakTracking.Enabled = false;
        try
        {
            Use(); // warm: JIT and the pool's first blocks
            long before = GC.GetAllocatedBytesForCurrentThread();
            Use();
            Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);
        }
        finally
        {
            NativeLeakTracking.Enabled = tracked;
        }

        static void Use()
        {
            NativeScratch<long> scratch = default;
            for (int size = 1; size <= 1 << 20; size *= 4)
            {
                scratch.Grow(size, keep: scratch.Capacity);
                scratch.Reserve(size * 2);
                scratch.Span.Fill(size);
            }
            scratch.Dispose();
        }
    }
}
