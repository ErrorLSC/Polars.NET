using System.Linq.Expressions;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>.NET's functions of numbers, each against LINQ to Objects to the last bit: signs, clamps, logarithms, whole parts of decimals.</summary>
public sealed class NumberFunctionTests
{
    private static readonly double[] s_edges = [double.NaN, double.NegativeInfinity, -1.5, -0.0, 0.0, 1e-7, 1, 3, double.MaxValue, double.PositiveInfinity];

    private static readonly Three[] s_rows = [.. from a in s_edges from b in s_edges from c in s_edges select new Three(a, b, c, (float)a, (float)b, (float)c, double.IsFinite(c) ? (int)Math.Clamp(c, -2000, 2000) : 1)];

    private static void Same<TRow, T>(TRow[] rows, Expression<Func<TRow, T>> of) => Assert.Equal(rows.AsQueryable().Select(of).ToList(), rows.AsQuery().Select(of).ToList());

    // (NaN has many bit patterns, and .NET does not say which it gives.)
    private static long Bits(double value) => double.IsNaN(value) ? long.MaxValue : BitConverter.DoubleToInt64Bits(value);

    private static void SameBits(Expression<Func<Three, double>> of)
    {
        List<double> expected = [.. s_rows.AsQueryable().Select(of)], found = s_rows.AsQuery().Select(of).ToList();
        int differs = Enumerable.Range(0, expected.Count).FirstOrDefault(i => Bits(expected[i]) != Bits(found[i]), -1);
        if (differs >= 0) Assert.Fail($"{of}: {expected[differs]:R}, not {found[differs]:R}, for {s_rows[differs]}");
    }

    [Fact]
    public void OfFloatingValues_AreDotNets()
    {
        SameBits(static x => Math.CopySign(x.A, x.B));
        SameBits(static x => Math.MaxMagnitude(x.A, x.B));
        SameBits(static x => Math.MinMagnitude(x.A, x.B));
        SameBits(static x => Math.Log10(x.A));
        SameBits(static x => Math.Log2(x.A));
        SameBits(static x => Math.Asinh(x.A));
        SameBits(static x => Math.Acosh(x.A));
        SameBits(static x => Math.Atanh(x.A));
        SameBits(static x => Math.Log(x.A, 2));
        SameBits(static x => Math.Log(x.A, 10));
        SameBits(static x => Math.Log(x.A, x.B));
        SameBits(static x => Math.ScaleB(x.A, x.N));
        SameBits(static x => Math.FusedMultiplyAdd(x.A, x.B, x.C));
        SameBits(static x => Math.IEEERemainder(x.A, x.B));
        Same(s_rows, static x => new { A = double.IsNegative(x.A), B = double.IsPositive(x.B), F = float.IsNegative(x.F) });
    }

    /// <summary>Math's leaves a value neither below nor above as it is; that of the number types has a NaN for a NaN bound, and 0.0 above -0.0.</summary>
    [Fact]
    public void AClamp_IsDotNets()
    {
        SameBits(static x => x.B > x.C ? 0 : Math.Clamp(x.A, x.B, x.C));
        SameBits(static x => x.B > x.C ? 0 : double.Clamp(x.A, x.B, x.C));
        SameBits(static x => x.G > x.H ? 0 : Math.Clamp(x.F, x.G, x.H));
        SameBits(static x => x.G > x.H ? 0 : float.Clamp(x.F, x.G, x.H));
        SameBits(static x => double.Clamp(x.A, -1, 2));
        Same(s_whole, static x => new { I = Math.Clamp(x.I, -2, 100), L = Math.Clamp(x.L, x.I, long.MaxValue), B = byte.Clamp(x.B, 3, 9), M = Math.Clamp(x.M, -1.5m, 7), N = Math.Clamp(x.M, 2, 3) * x.M });
    }

    /// <summary>Where .NET raises (bounds the wrong way around, the sign of a NaN) the row has null.</summary>
    [Fact]
    public void WhereDotNetRaises_ThereIsNull()
    {
        var found = ((Three[])[new(double.NaN, 2, 1, 1, 2, 1, 1), new(-5, 1, 2, -5, 1, 2, 1)]).AsQuery()
            .Select(static x => new { S = (int?)Math.Sign(x.A), C = (double?)Math.Clamp(x.A, x.B, x.C), D = (double?)double.Clamp(x.A, x.B, x.C), F = (float?)float.Clamp(x.F, x.G, x.H) }).ToList();
        Assert.Equal([new { S = (int?)null, C = (double?)null, D = (double?)null, F = (float?)null }, new { S = (int?)-1, C = (double?)1.0, D = (double?)1.0, F = (float?)1f }], found);
    }

    [Fact]
    public void Signs_AreDotNets()
    {
        Same([.. s_rows.Where(static x => !double.IsNaN(x.A))], static x => new { A = Math.Sign(x.A), F = Math.Sign(x.F) });
        Same(s_whole, static x => new { I = Math.Sign(x.I), L = (long)Math.Sign(x.L), M = Math.Sign(x.M) * x.I, S = Math.Sign((short)x.B) });
    }

    /// <summary>A whole number above or below may have a digit more; what was cut off is nothing for a whole one.</summary>
    [Fact]
    public void TheWholePartOfADecimal_IsDotNets()
    {
        Same(s_whole, static x => new { F = Math.Floor(x.M), C = decimal.Ceiling(x.M), T = decimal.Truncate(x.M), I = decimal.IsInteger(x.M), Carried = Math.Ceiling(x.M) * 10 + Math.Floor(x.M - 0.5m) });
    }

    /// <summary>A carry past the 38 digits a decimal holds fails the query, as rounding does.</summary>
    [Fact]
    public void AWholePartOfTooManyDigits_Fails()
    {
        Whole[] rows = [new(1, 1, 1, -99_999_999_999_999_999_999.5m)]; // (18 places, and 20 digits before them)
        Same(rows, static x => new { C = Math.Ceiling(x.M), T = Math.Truncate(x.M) });
        Assert.Throws<OverflowException>(() => rows.AsQuery().Select(static x => Math.Floor(x.M)).ToList());
    }

    [Fact]
    public void TheMeanOfAListOfDecimals_IsOne()
    {
        Listed[] rows = [new(1, [1.25m, 2.5m, -3m], [1.1m, null, 2.2m]), new(2, [1m, 1m, 2m], [0.5m]), new(3, [79_228_162_514_264m], [7m])];
        // (A column's decimals have 18 places.)
        Assert.Equal(rows.Select(static x => (Math.Round(x.Of.Average(), 18), Math.Round(x.Some.Average()!.Value, 18), Math.Round(x.Of.Average(static m => m * 2), 18))),
            rows.AsQuery().Select(static x => new { A = x.Of.Average(), B = x.Some.Average(), C = x.Of.Average(static m => m * 2) }).ToList().Select(static x => (x.A, x.B!.Value, x.C)));
        // As an operand it is a decimal too.
        Same(rows, static x => new { Above = x.Of.Average() > 0.26m, Sum = Math.Round(x.Of.Average() * 3 + x.Id, 2) });
        // Without an item there is none.
        Assert.Equal([null], ((Listed[])[new(1, [], [null])]).AsQuery().Select(static x => x.Some.Average()).ToList());
    }

    /// <summary>Each operand is bound once, however deep they nest.</summary>
    [Fact]
    public void NestedMagnitudes_AreBoundOnce()
    {
        ParameterExpression x = Expression.Parameter(typeof(Three), "x");
        Expression value = Expression.Property(x, nameof(Three.A));
        for (int i = 0; i < 40; i++) value = Expression.Call(typeof(Math), i % 2 == 0 ? nameof(Math.MaxMagnitude) : nameof(Math.CopySign), null, value, Expression.Constant(i - 30.0));
        Same(s_rows[^1..], Expression.Lambda<Func<Three, double>>(value, x));
    }

    private static readonly Whole[] s_whole =
    [
        .. ((decimal[])[0, 0.5m, -0.5m, 9.99m, -9.99m, 7, -7, 0.000000000000000001m, -0.000000000000000001m, 9.5m, 1234567890123.000000000000000001m, -1234567890123.999999999999999999m])
            .Select(static (m, i) => new Whole(i - 5, (i - 5) * 3_000_000_000L, (byte)(i * 2), m)),
        new(int.MinValue, long.MinValue, 0, 1), new(int.MaxValue, long.MaxValue, 255, -1),
    ];

    internal sealed record Three(double A, double B, double C, float F, float G, float H, int N);

    internal sealed record Whole(int I, long L, byte B, decimal M);

    internal sealed record Listed(int Id, decimal[] Of, decimal?[] Some);
}
