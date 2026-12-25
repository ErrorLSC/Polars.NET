using Kaminari.Sazanami.Blocks;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="BlockKernels.Repeated"/> and <see cref="BlockKernels.Cycled"/>: the row numbers of rows that are each given many times
/// one after another, and of a run of rows given again and again, against the division they stand for.
/// </summary>
public unsafe class RowNumbersTests
{
    [Fact]
    public void RepeatedAndCycledRows_AreThoseOfADivisionAndItsRest_FromAnyPlaceOn()
    {
        var random = new Random(20261225);
        for (int round = 0; round < 2000; round++)
        {
            // Runs of one row and of many; from the first place of a turn, its last, or one between; none, part of a turn, several turns.
            int each = random.Next(4) == 0 ? 1 : random.Next(1, 40), first = random.Next(1000);
            int phase = random.Next(3) switch { 0 => 0, 1 => each - 1, _ => random.Next(each) };
            int count = random.Next(4) switch { 0 => 0, 1 => random.Next(1, each + 1), _ => random.Next(1, 4 * each + 2) };
            int[] repeated = new int[count + 2], cycled = new int[count + 2];
            repeated.AsSpan().Fill(-7);
            cycled.AsSpan().Fill(-7);
            fixed (int* r = repeated, c = cycled)
            {
                BlockKernels.Repeated(first, each, phase, r + 1, count);
                BlockKernels.Cycled(first, each, phase, c + 1, count);
            }
            for (int i = 0; i < count; i++)
            {
                Assert.True(first + (phase + i) / each == repeated[i + 1], $"repeated: each {each}, phase {phase}, place {i} of {count}");
                Assert.True(first + (phase + i) % each == cycled[i + 1], $"cycled: each {each}, phase {phase}, place {i} of {count}");
            }
            // Nothing before the first place or behind the last.
            Assert.Equal((-7, -7, -7, -7), (repeated[0], repeated[^1], cycled[0], cycled[^1]));
        }
    }

    [Fact]
    public void APlaceOutsideATurn_IsRefused()
    {
        int* rows = stackalloc int[4];
        foreach ((int each, int phase) in ((int, int)[])[(0, 0), (-1, 0), (3, 3), (3, -1), (-1, -5)]) // the last: a turn of no rows, however many its place says are left of it
        {
            int e = each, p = phase;
            Assert.ThrowsAny<ArgumentOutOfRangeException>(() => Fill(e, p, repeated: true));
            Assert.ThrowsAny<ArgumentOutOfRangeException>(() => Fill(e, p, repeated: false));
        }

        static void Fill(int each, int phase, bool repeated)
        {
            int* into = stackalloc int[4];
            if (repeated) BlockKernels.Repeated(0, each, phase, into, 4);
            else BlockKernels.Cycled(0, each, phase, into, 4);
        }
    }
}
