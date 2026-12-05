using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="VectorKernels.IndexOfNthZero"/> against a byte-by-byte count: every n up to past the last zero, over
/// lengths around the 64-byte words, zeros sparse, dense and in runs, the span starting anywhere in its array.
/// </summary>
public class VectorKernelsTests
{
    private static (int Index, int Zeros) Naive(ReadOnlySpan<byte> bytes, int n)
    {
        int count = 0;
        for (int i = 0; i < bytes.Length; i++)
        {
            if (bytes[i] != 0) continue;
            if (count == n) return (i, n);
            count++;
        }
        return (-1, count);
    }

    [Theory]
    [InlineData(0.0)]
    [InlineData(0.05)]
    [InlineData(0.5)]
    [InlineData(0.95)]
    [InlineData(1.0)]
    public void IndexOfNthZero_finds_the_zero_a_byte_by_byte_count_does(double density)
    {
        var random = new Random((int)(density * 100));
        foreach (int length in (int[])[0, 1, 63, 64, 65, 127, 128, 129, 200, 1000])
        {
            byte[] array = new byte[length + 7];
            for (int i = 0; i < array.Length; i++) array[i] = random.NextDouble() < density ? (byte)0 : (byte)random.Next(1, 4);
            // Runs of zeros and of others, as repetition levels of long lists and of empty ones make.
            if (length > 100) array.AsSpan(30, 70).Fill(random.Next(2) == 0 ? (byte)0 : (byte)1);
            int offset = random.Next(8);
            ReadOnlySpan<byte> bytes = array.AsSpan(offset, length);
            int zeros = bytes.Count((byte)0);
            for (int n = 0; n <= zeros + 1; n++)
            {
                int index = VectorKernels.IndexOfNthZero(bytes, n, out int found);
                Assert.Equal(Naive(bytes, n), (index, found));
            }
        }
    }
}
