using System.Runtime.InteropServices;
using Kaminari.Sazanami.Buffers;

namespace Polars.Config.Tests;

/// <summary>
/// The leak record follows the memory native buffers hold, by address: a buffer is in it while it holds memory, once
/// however often it grows (growing moves the memory), and leaves it when it frees or hands over its memory. The record is
/// process-wide: serial.
/// </summary>
public class NativeLeakRecordTests
{
    private static int Recorded(Type type) => NativeLeakTracking.Live.Count(a => a.Type == type);

    [Fact]
    public void NativeArray_IsRecordedOnce_WhileItHoldsMemory()
    {
        Assert.True(NativeLeakTracking.Enabled); // LeakCheckFramework
        Type type = typeof(NativeArray<Guid>);
        int before = Recorded(type);
        using (var array = new NativeArray<Guid>())
        {
            Assert.Equal(before, Recorded(type)); // nothing held yet
            array.Grow(8, keep: 0);
            Assert.Equal(before + 1, Recorded(type));
            array.Grow(100_000, keep: 8); // moved
            Assert.Equal(before + 1, Recorded(type));
            array.Reserve(1_000_000);
            Assert.Equal(before + 1, Recorded(type));
            array.Dispose();
            Assert.Equal(before, Recorded(type));
            array.Reserve(4); // usable again
            Assert.Equal(before + 1, Recorded(type));
        }
        Assert.Equal(before, Recorded(type));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public unsafe void NativeByteBuffer_IsRecordedOnce_WhileItHoldsMemory(bool pooled)
    {
        Assert.True(NativeLeakTracking.Enabled);
        Type type = typeof(NativeByteBuffer);
        int before = Recorded(type);
        var buffer = new NativeByteBuffer(0, pooled);
        Assert.Equal(before, Recorded(type));
        buffer.EnsureCapacity(16);
        Assert.Equal(before + 1, Recorded(type));
        buffer.EnsureCapacity(1 << 20); // moved
        Assert.Equal(before + 1, Recorded(type));
        buffer.Empty();
        Assert.Equal(before, Recorded(type));
        buffer.EnsureCapacity(32);
        Assert.Equal(before + 1, Recorded(type));
        if (pooled)
        {
            buffer.Release();
        }
        else
        {
            byte* detached = buffer.Detach(); // the caller's from now on
            Assert.Equal(before, Recorded(type));
            NativeMemory.Free(detached);
        }
        Assert.Equal(before, Recorded(type));
    }
}
