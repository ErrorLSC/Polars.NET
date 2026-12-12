using Kaminari.Sazanami.Buffers;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="NativeScratch{T}"/>, the struct twin of <see cref="NativeArray{T}"/>: growth keeps what it is told to keep
/// and nothing more (the rest is undefined: 0xCC here, see <see cref="Poisoned"/>), reserving keeps nothing, the indexer
/// is checked, disposal empties it, and the leak record follows the memory it holds by address.
/// </summary>
public class NativeScratchTests
{
    [Fact]
    public void Grow_KeepsTheFirstValues_TheRestIsUndefined()
    {
        NativeScratch<int> scratch = default;
        try
        {
            Assert.Equal(0, scratch.Capacity);
            Assert.True(scratch.Span.IsEmpty);
            scratch.Grow(10, keep: 0);
            Assert.InRange(scratch.Capacity, 10, 64);
            for (int i = 0; i < scratch.Capacity; i++) scratch[i] = i + 1;
            int before = scratch.Capacity;
            scratch.Grow(before + 1, keep: 5);
            Assert.True(scratch.Capacity >= 2 * before);
            Assert.Equal([1, 2, 3, 4, 5], scratch.AsSpan(0, 5).ToArray());
            Assert.All(scratch.AsSpan(5).ToArray(), v => Assert.Equal(unchecked((int)0xCCCCCCCC), v));

            // Already large enough: nothing moves.
            scratch[0] = 42;
            scratch.Grow(scratch.Capacity, keep: 0);
            Assert.Equal(42, scratch.At(0));
        }
        finally
        {
            scratch.Dispose();
        }
    }

    [Fact]
    public void Reserve_KeepsNothing_UnlessLargeEnough()
    {
        NativeScratch<byte> scratch = default;
        try
        {
            scratch.Reserve(16);
            scratch.Span.Fill(1);
            scratch.Reserve(scratch.Capacity);
            Assert.All(scratch.Span.ToArray(), v => Assert.Equal(1, v));
            scratch.Reserve(1000);
            Assert.True(scratch.Capacity >= 1000);
            Assert.All(scratch.Span.ToArray(), v => Assert.Equal(0xCC, v));
            scratch.Clear();
            Assert.All(scratch.Span.ToArray(), v => Assert.Equal(0, v));
        }
        finally
        {
            scratch.Dispose();
        }
    }

    [Fact]
    public void TheIndexer_IsChecked_AndDisposalEmpties()
    {
        NativeScratch<uint> scratch = default;
        scratch.Reserve(4);
        Assert.Throws<IndexOutOfRangeException>(() => Read(ref scratch, scratch.Capacity));
        Assert.Throws<IndexOutOfRangeException>(() => Read(ref scratch, -1));
        Assert.Throws<ArgumentOutOfRangeException>(() => Grow(ref scratch, scratch.Capacity * 4, scratch.Capacity + 1));
        scratch.Dispose();
        Assert.Equal(0, scratch.Capacity);
        Assert.True(scratch.Span.IsEmpty);
        scratch.Dispose();
        scratch.Grow(3, keep: 0); // usable again
        Assert.True(scratch.Capacity >= 3);
        scratch.Dispose();

        static uint Read(ref NativeScratch<uint> scratch, int index) => scratch[index];
        static void Grow(ref NativeScratch<uint> scratch, int size, int keep) => scratch.Grow(size, keep);
    }

    [Fact]
    public void TheLeakRecord_HoldsTheMemoryWhileItIsHeld()
    {
        // A type no other test scratches with: the record is shared by the tests running alongside.
        static int Recorded() => NativeLeakTracking.Live.Count(a => a.Type == typeof(NativeScratch<Guid>));
        Assert.True(NativeLeakTracking.Enabled); // LeakCheckFramework
        NativeScratch<Guid> scratch = default;
        scratch.Reserve(8);
        Assert.Equal(1, Recorded());
        scratch.Grow(1000, keep: 8); // moved: the old block leaves the record, the new one joins it
        Assert.Equal(1, Recorded());
        scratch.Dispose();
        Assert.Equal(0, Recorded());
        scratch.Dispose();
        Assert.Equal(0, Recorded());
    }
}
