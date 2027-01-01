using System.Text;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

public class TextSimilarityTests
{
    /// <summary>Against the plain forms of both: the whole table of distances, and a search through the window for each character. The long ones lie in native memory.</summary>
    [Fact]
    public void Measures_AreThoseOfThePlainForms()
    {
        Random random = new(7);
        Span<char> x = stackalloc char[120], y = stackalloc char[120];
        for (int round = 0; round < 400; round++)
        {
            ReadOnlySpan<char> letters = round % 2 == 0 ? "abcd" : "aéb語";
            int most = round % 20 == 0 ? 120 : 12;
            Span<char> first = x[..random.Next(1, most)], second = y[..random.Next(1, most)];
            random.GetItems(letters, first);
            random.GetItems(letters, second);
            Assert.Equal(Damerau(first, second), Of(TextMeasure.Damerau, first, second));
            Assert.Equal(Jaro(first, second), Of(TextMeasure.Jaro, first, second));
        }

        static double Of(TextMeasure measure, ReadOnlySpan<char> first, ReadOnlySpan<char> second)
        {
            Span<byte> x = stackalloc byte[3 * first.Length], y = stackalloc byte[3 * second.Length];
            Assert.True(TextSimilarity.TryOf(measure, x[..Encoding.UTF8.GetBytes(first, x)], y[..Encoding.UTF8.GetBytes(second, y)], out double value));
            return value;
        }
    }

    // Lowrance and Wagner 1975.
    private static int Damerau(ReadOnlySpan<char> x, ReadOnlySpan<char> y)
    {
        int width = y.Length + 1;
        Span<int> table = stackalloc int[(x.Length + 1) * width]; // every place is written
        for (int i = 0; i <= x.Length; i++)
        {
            for (int j = 0; j <= y.Length; j++)
            {
                if (i == 0 || j == 0)
                {
                    table[i * width + j] = i + j;
                    continue;
                }
                int least = Math.Min(table[(i - 1) * width + j - 1] + (x[i - 1] == y[j - 1] ? 0 : 1), 1 + Math.Min(table[(i - 1) * width + j], table[i * width + j - 1]));
                int k = x[..(i - 1)].LastIndexOf(y[j - 1]), l = y[..(j - 1)].LastIndexOf(x[i - 1]);
                if (k >= 0 && l >= 0) least = Math.Min(least, table[k * width + l] + i - k - 2 + 1 + j - l - 2);
                table[i * width + j] = least;
            }
        }
        return table[^1];
    }

    private static double Jaro(ReadOnlySpan<char> x, ReadOnlySpan<char> y)
    {
        int reach = Math.Max(Math.Max(x.Length, y.Length) / 2 - 1, 0), common = 0, moved = 0;
        Span<bool> taken = stackalloc bool[y.Length]; // zeroed by Clear
        taken.Clear();
        Span<char> found = stackalloc char[x.Length];
        for (int i = 0; i < x.Length; i++)
        {
            for (int j = Math.Max(0, i - reach); j < Math.Min(y.Length, i + reach + 1); j++)
            {
                if (taken[j] || x[i] != y[j]) continue;
                taken[j] = true;
                found[common++] = x[i];
                break;
            }
        }
        for (int j = 0, seen = 0; j < y.Length; j++)
        {
            if (taken[j] && found[seen++] != y[j]) moved++;
        }
        double same = common;
        return common == 0 ? 0 : (same / x.Length + same / y.Length + (same - moved / 2) / same) / 3;
    }
}
