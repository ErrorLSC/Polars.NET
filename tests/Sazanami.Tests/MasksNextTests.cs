using Kaminari.Sazanami.Filters;

namespace Sazanami.Tests;

/// <summary><see cref="Masks.NextSet"/> and <see cref="Masks.NextClear"/> against a model: the first such bit in a range, else its end.</summary>
public class MasksNextTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(63)]
    [InlineData(64)]
    [InlineData(65)]
    [InlineData(300)]
    public void TheNextBit_IsTheFirstOfItsKindInTheRange(int rows)
    {
        var random = new Random(rows);
        for (int round = 0; round < 20; round++)
        {
            ulong[] mask = new ulong[Masks.Words(rows) + 1]; // a word past the range: its bits are never looked at
            double density = round % 4 switch { 0 => 1.0, 1 => 0.0, 2 => 0.5, _ => 0.03 };
            for (int i = 0; i < 64 * mask.Length; i++)
            {
                if (random.NextDouble() < density) mask[i >> 6] |= 1UL << (i & 63);
            }
            for (int from = 0; from <= rows; from++)
            {
                int end = random.Next(from, rows + 1);
                Assert.Equal(Model(mask, from, end, true), Masks.NextSet(mask, from, end));
                Assert.Equal(Model(mask, from, end, false), Masks.NextClear(mask, from, end));
            }
        }

        static int Model(ulong[] mask, int from, int end, bool set)
        {
            for (int i = from; i < end; i++)
            {
                if ((mask[i >> 6] >> (i & 63) & 1) != 0 == set) return i;
            }
            return end;
        }
    }
}
