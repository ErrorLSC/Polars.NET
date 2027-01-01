namespace Kaminari.Sazanami.Kernels;

/// <summary>Divisors, factorials and combinations of whole numbers, exact; refused where the type has no room for the result.</summary>
internal static class WholeNumbers
{
    /// <summary>The greatest number that divides both: 0 of two zeros, refused where it is 2^63.</summary>
    public static bool TryGreatestDivisor(long a, long b, out long divisor)
    {
        ulong found = GreatestDivisor(Magnitude(a), Magnitude(b));
        divisor = (long)found;
        return found <= long.MaxValue;
    }

    /// <summary>The least number above 0 that both divide, 0 where one is 0; refused beyond a <see cref="long"/>.</summary>
    public static bool TryLeastMultiple(long a, long b, out long multiple)
    {
        multiple = 0;
        if (a == 0 || b == 0) return true;
        ulong x = Magnitude(a), y = Magnitude(b);
        UInt128 product = (UInt128)(x / GreatestDivisor(x, y)) * y;
        multiple = (long)(ulong)product;
        return product <= long.MaxValue;
    }

    /// <summary>The product of the numbers from 1 to <paramref name="n"/>; refused below 0 and above 33, where it has more than 38 digits.</summary>
    public static bool TryFactorial(long n, out Int128 product)
    {
        product = 1;
        if (n is < 0 or > 33) return false;
        for (long i = 2; i <= n; i++) product *= i;
        return true;
    }

    /// <summary>In how many ways <paramref name="k"/> of <paramref name="n"/> things are chosen, 0 where there are fewer; refused below 0 and where it has more than 38 digits.</summary>
    public static bool TryCombinations(long n, long k, out Int128 ways)
    {
        ways = 0;
        if (n < 0 || k < 0) return false;
        if (k > n) return true;
        k = Math.Min(k, n - k);
        ways = 1;
        Int128 limit = PowersOfTen.Int128s[38];
        // (Each step gives the ways to choose i of n - k + i, a whole number and no smaller than the one before: 2^127 is passed after 130 steps at the latest.)
        for (long i = 1; i <= k; i++)
        {
            long common = (long)GreatestDivisor((ulong)(ways % i), (ulong)i);
            ways /= common;
            long factor = (n - k + i) / (i / common);
            if (ways > (limit - 1) / factor) return false;
            ways *= factor;
        }
        return true;
    }

    private static ulong Magnitude(long value) => value < 0 ? (ulong)-value : (ulong)value;

    private static ulong GreatestDivisor(ulong a, ulong b)
    {
        while (b != 0) (a, b) = (b, a % b);
        return a;
    }
}
