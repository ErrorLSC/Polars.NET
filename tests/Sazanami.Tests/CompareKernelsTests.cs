using Kaminari.Sazanami.Filters;
using static Kaminari.Sazanami.Filters.ValueTests;

namespace Sazanami.Tests;

/// <summary>The comparisons of 128-bit integers, which no vector has as elements, against <see cref="Int128"/>'s own.</summary>
public sealed class CompareKernelsTests
{
    // Halves that are equal, one apart, and at both ends of the signed and of the unsigned range.
    private static readonly ulong[] Halves = [0, 1, 2, long.MaxValue, 1UL << 63, (1UL << 63) + 1, ulong.MaxValue - 1, ulong.MaxValue];

    private static readonly Int128[] Pool = [.. Halves.SelectMany(static high => Halves.Select(low => new Int128(high, low)))];

    [Fact]
    public void Int128_AgainstAScalar()
    {
        foreach (int length in (int[])[0, 1, 63, 64, 65, 128, 300])
        {
            foreach (Int128 scalar in Pool)
            {
                // Every value of the pool at every place in a word, over the lengths and scalars.
                Int128[] values = [.. Enumerable.Range(0, length).Select(i => Pool[(i * 5 + (int)(scalar & 63)) % Pool.Length])];
                Int128[] scalars = [.. Enumerable.Repeat(scalar, length)];
                All(values, scalars, (test, mask) => test.Scalar(values, scalar, mask));
            }
        }
    }

    [Fact]
    public void Int128_Pairwise()
    {
        Int128[] left = [.. Pool.SelectMany(static a => Enumerable.Repeat(a, Pool.Length)), 1, 2, 3];
        Int128[] right = [.. Enumerable.Repeat(Pool, Pool.Length).SelectMany(static p => p), 2, 2, 2];
        All(left, right, (test, mask) => test.Pairs(left, right, mask));
    }

    private static void All(Int128[] left, Int128[] right, Action<Kernel, ulong[]> run)
    {
        Kernel[] kernels =
        [
            new Kernel<Eq<Int128>>(static (a, b) => a == b), new Kernel<NotEq<Int128>>(static (a, b) => a != b), new Kernel<Lt<Int128>>(static (a, b) => a < b),
            new Kernel<LtEq<Int128>>(static (a, b) => a <= b), new Kernel<Gt<Int128>>(static (a, b) => a > b), new Kernel<GtEq<Int128>>(static (a, b) => a >= b),
            new Kernel<TotalLt<Int128>>(static (a, b) => a < b), new Kernel<TotalGtEq<Int128>>(static (a, b) => a >= b),
            new Kernel<IsNaN<Int128>>(static (_, _) => false), new Kernel<NotNaN<Int128>>(static (_, _) => true),
        ];
        foreach (Kernel kernel in kernels)
        {
            var mask = new ulong[(left.Length + 63) / 64];
            mask.AsSpan().Fill(0xCCCCCCCCCCCCCCCC);
            run(kernel, mask);
            for (int i = 0; i < mask.Length * 64; i++)
            {
                bool expected = i < left.Length && kernel.Holds(left[i], right[i]), actual = (mask[i >> 6] >> (i & 63) & 1) != 0;
                if (expected != actual) Assert.Fail($"{kernel.GetType().GenericTypeArguments[0].Name}, row {i} of {left.Length}: {actual}{(i < left.Length ? $" for {left[i]} and {right[i]}" : "")}");
            }
        }
    }

    private abstract class Kernel(Func<Int128, Int128, bool> holds)
    {
        public Func<Int128, Int128, bool> Holds => holds;

        public abstract void Scalar(Int128[] values, Int128 scalar, ulong[] mask);

        public abstract void Pairs(Int128[] left, Int128[] right, ulong[] mask);
    }

    private sealed class Kernel<TTest>(Func<Int128, Int128, bool> holds) : Kernel(holds) where TTest : struct, IValueTest<Int128>
    {
        public override void Scalar(Int128[] values, Int128 scalar, ulong[] mask) => CompareKernels.Run<Int128, TTest>(values, scalar, mask);

        public override void Pairs(Int128[] left, Int128[] right, ulong[] mask) => CompareKernels.Run<Int128, TTest>(left, right, mask);
    }
}
