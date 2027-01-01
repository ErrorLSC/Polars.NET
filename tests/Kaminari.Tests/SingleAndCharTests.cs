using System.Linq.Expressions;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>.NET's functions of numbers of 32 bits, to the last bit, and characters as numbers, each against LINQ to Objects.</summary>
public sealed class SingleAndCharTests
{
    private static readonly float[] s_edges = [float.NaN, float.NegativeInfinity, -1.5f, -0f, 0f, float.Epsilon, 0.3f, 1, 2, 10, 1000, float.MaxValue, float.PositiveInfinity];

    private static readonly Row[] s_rows = [.. from a in s_edges from b in s_edges select new Row(a, b, float.IsFinite(b) ? (int)Math.Clamp(b, -200, 200) : 1)];

    private static void Same<TRow, T>(TRow[] rows, Expression<Func<IQueryable<TRow>, IQueryable<T>>> of) => Assert.Equal(of.Compile()(rows.AsQueryable()).ToList(), of.Compile()(rows.AsQuery()).ToList());

    // (NaN has many bit patterns, and .NET does not say which it gives.)
    private static int Bits(float value) => float.IsNaN(value) ? int.MaxValue : BitConverter.SingleToInt32Bits(value);

    private static void SameBits(Expression<Func<Row, float>> of)
    {
        List<float> expected = [.. s_rows.AsQueryable().Select(of)], found = s_rows.AsQuery().Select(of).ToList();
        int differs = Enumerable.Range(0, expected.Count).FirstOrDefault(i => Bits(expected[i]) != Bits(found[i]), -1);
        if (differs >= 0) Assert.Fail($"{of}: {expected[differs]:R}, not {found[differs]:R}, for {s_rows[differs]}");
    }

    [Fact]
    public void FunctionsOfASingle_AreDotNets()
    {
        SameBits(static x => MathF.Sqrt(x.A));
        SameBits(static x => MathF.Cbrt(x.A));
        SameBits(static x => MathF.Exp(x.A));
        SameBits(static x => MathF.Log(x.A));
        SameBits(static x => MathF.Log2(x.A));
        SameBits(static x => float.Log10(x.A));
        SameBits(static x => MathF.Sin(x.A));
        SameBits(static x => MathF.Cos(x.A));
        SameBits(static x => MathF.Tan(x.A));
        SameBits(static x => MathF.Asin(x.A));
        SameBits(static x => MathF.Acos(x.A));
        SameBits(static x => MathF.Atan(x.A));
        SameBits(static x => MathF.Sinh(x.A));
        SameBits(static x => MathF.Cosh(x.A));
        SameBits(static x => float.Tanh(x.A));
        SameBits(static x => MathF.Asinh(x.A));
        SameBits(static x => MathF.Acosh(x.A));
        SameBits(static x => MathF.Atanh(x.A));
    }

    [Fact]
    public void FunctionsOfTwoSingles_AreDotNets()
    {
        SameBits(static x => MathF.Pow(x.A, x.B));
        SameBits(static x => MathF.Atan2(x.A, x.B));
        SameBits(static x => MathF.Log(x.A, x.B));
        SameBits(static x => float.Log(x.A, 10));
        SameBits(static x => MathF.IEEERemainder(x.A, x.B));
        SameBits(static x => MathF.CopySign(x.A, x.B));
        SameBits(static x => MathF.MaxMagnitude(x.A, x.B));
        SameBits(static x => float.MinMagnitude(x.A, x.B));
        SameBits(static x => MathF.ScaleB(x.A, x.N));
        SameBits(static x => MathF.FusedMultiplyAdd(x.A, x.B, 0.1f));
        Same(s_rows, static q => q.Select(static x => new { Of = MathF.ILogB(x.A), Too = float.ILogB(x.B) }));
    }

    /// <summary>The result is a float wherever it goes: beside a double, in a condition, a key, an aggregate; and an aggregate is its operand.</summary>
    [Fact]
    public void ASinglesFunction_IsASingle()
    {
        Row[] rows = [.. Enumerable.Range(1, 30).Select(static i => new Row(i * 0.7f, i, i % 3))];
        Same(rows, static q => q.Where(static x => MathF.Sqrt(x.A) > 2 && MathF.Log(x.A) < 2.5).Select(static x => new { D = MathF.Sin(x.A) + 0.1, F = MathF.Sin(x.A) + x.B, M = Math.Sin(x.A), C = (double)MathF.Exp(x.A) }));
        Same(rows, static q => q.OrderByDescending(static x => MathF.Cos(x.A)).Select(static x => x.B));
        Same(rows, static q => q.GroupBy(static x => MathF.Sqrt(x.N)).OrderBy(static g => g.Key).Select(static g => new { g.Key, N = g.Count(), Most = g.Max(static x => MathF.Tan(x.A)) }));
        // (Of whole numbers, whose sums are exact in any order.)
        Same(rows, static q => q.GroupBy(static x => x.N).OrderBy(static g => g.Key).Select(static g => new { Sum = g.Sum(static x => MathF.Pow(x.B, 2)), Mean = g.Average(static x => MathF.Pow(x.B, 2)), Of = MathF.Sqrt(g.Sum(static x => x.B)), OfMean = MathF.Sqrt(g.Average(static x => x.B)), OfMost = MathF.Pow(g.Max(static x => x.B), 0.5f) }));
    }

    private static readonly Text[] s_texts = [.. ((char[])['\0', 'a', 'Z', '0', '\x7F', '\x80', 'é', '߿', 'ࠀ', '漢', '\uFFFD', '\uFFFF']).Select(static (c, i) => new Text(c, i % 2 == 0 ? c : null, c - 1, (ushort)(c + 1), c * 65_537L))];

    [Fact]
    public void ACharacter_IsItsNumber()
    {
        Same(s_texts, static q => q.Select(static x => new { I = (int)x.C, N = (int?)x.Some, D = (double)x.C, B = (byte)x.C, Next = x.C + 1, To = Convert.ToInt32(x.C), By = x.C.CompareTo('b'), In = char.IsBetween(x.C, 'A', 'a') }));
        // By the number of their units, of whatever length they are in UTF-8.
        Same(s_texts, static q => q.Where(static x => x.C >= 'Z' && x.C > x.I).OrderByDescending(static x => x.C).Select(static x => x.C));
        // The first unit of a character of two.
        Same([new Text('a', null, 0, 0, 0)], static q => q.Select(static x => (int)(x.C + "😀")[1]));
    }

    [Fact]
    public void ANumber_IsItsCharacter()
    {
        // Wrapped, as an unchecked conversion is; -1 is FFFF.
        Same(s_texts, static q => q.Select(static x => new { I = (char)x.I, L = (char)x.L, U = (char)x.U, N = (char?)(x.Some + 1), To = Convert.ToChar(x.U), Up = (char)(x.C ^ 1), F = (char)(x.I + 0.5) }));
        Same(s_texts, static q => q.GroupBy(static x => (char)(x.I & 1 | 'a')).OrderBy(static g => g.Key).Select(static g => new { g.Key, N = g.Count() }));
        // A surrogate alone is written as U+FFFD; where .NET raises there is null.
        Text[] rows = [new('a', null, 0xD800, 0xDFFF, -1), new('a', null, 65, 66, 65_536)];
        Assert.Equal([('\uFFFD', '\uFFFD', null), ('A', 'B', null)], rows.AsQuery().Select(static x => new { I = (char)x.I, U = Convert.ToChar(x.U), L = (char?)Convert.ToChar(x.L) }).ToList().Select(static x => (x.I, x.U, x.L)));
    }

    /// <summary>Null for a null.</summary>
    [Fact]
    public void OfANull_ThereIsNull()
    {
        Maybe[] rows = [new(null, null), new(4, 'a')];
        Assert.Equal([(null, null, null, null), (2f, 8f, 2, 97)],
            rows.AsQuery().Select(static x => new { S = (float?)MathF.Sqrt(x.F!.Value), P = (float?)MathF.ScaleB(x.F!.Value, 1), L = (int?)MathF.ILogB(x.F!.Value), C = (int?)x.C }).ToList().Select(static x => (x.S, x.P, x.L, x.C)));
    }

    internal sealed record Row(float A, float B, int N);

    internal sealed record Text(char C, char? Some, int I, ushort U, long L);

    internal sealed record Maybe(float? F, char? C);
}
