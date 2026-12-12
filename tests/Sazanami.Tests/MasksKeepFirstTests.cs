using Kaminari.Sazanami.Filters;

namespace Sazanami.Tests;

/// <summary><see cref="Masks.KeepFirst"/> against a model: the first set bits kept in row order, the rest cleared.</summary>
public class MasksKeepFirstTests
{
    [Theory]
    [InlineData(0, 0)]
    [InlineData(1, 0)]
    [InlineData(64, 10)]
    [InlineData(64, 64)]
    [InlineData(65, 1)]
    [InlineData(200, 7)]
    [InlineData(1000, 0)]
    [InlineData(1000, 999)]
    [InlineData(1000, 5000)]
    public void TheFirstSetBits_AreKept(int rows, int most)
    {
        var random = new Random(rows * 31 + most);
        for (int round = 0; round < 20; round++)
        {
            ulong[] mask = new ulong[Masks.Words(rows)];
            double density = round % 4 switch { 0 => 1.0, 1 => 0.0, 2 => 0.5, _ => 0.03 };
            for (int i = 0; i < rows; i++)
            {
                if (random.NextDouble() < density) mask[i >> 6] |= 1UL << (i & 63);
            }
            List<int> set = [.. Enumerable.Range(0, rows).Where(i => (mask[i >> 6] >> (i & 63) & 1) != 0)];
            List<int> expected = [.. set.Take(most)];

            int kept = Masks.KeepFirst(mask, most);

            Assert.Equal(expected.Count, kept);
            Assert.Equal(expected, Enumerable.Range(0, rows).Where(i => (mask[i >> 6] >> (i & 63) & 1) != 0));
            Assert.Equal(expected.Count, Masks.Count(mask));
        }
    }
}
