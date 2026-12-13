using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public record LtRow(string Key, double Y, float F, long N);

/// <summary>
/// A literal keeps its .NET type where no column gives it one (both branches of a conditional, a constant column): the
/// engine's untyped literals became Int32 and Float64 there, so a sum of longs overflowed and a float column was a double.
/// </summary>
public class LinqLiteralTypeTests
{
    private static readonly LtRow[] Rows = [new("p", 1, 0.1f, 1), new("q", 20, 2, 2), new("q", 30, 3, 3)];

    private static void AssertMatches<T>(Func<IQueryable<LtRow>, IQueryable<T>> query)
    {
        using var df = DataFrame.FromRows(Rows);
        Assert.Equal(query(Rows.AsQueryable()).ToList(), query(df.AsQueryable<LtRow>()).ToList());
    }

    [Fact]
    public void Conditional_Literals_Give_Columns_Of_Their_Type()
    {
        using var df = DataFrame.FromRows(Rows);
        using var typed = df.AsQueryable<LtRow>().Select(r => new
        {
            r.Y,
            I8 = r.Y > 18 ? (sbyte)1 : (sbyte)0,
            I16 = r.Y > 18 ? (short)1 : (short)0,
            I32 = r.Y > 18 ? 1 : 0,
            I64 = r.Y > 18 ? 1L : 0L,
            U8 = r.Y > 18 ? (byte)1 : (byte)0,
            U16 = r.Y > 18 ? (ushort)1 : (ushort)0,
            U32 = r.Y > 18 ? 1u : 0u,
            U64 = r.Y > 18 ? ulong.MaxValue : 0ul,
            F32 = r.Y > 18 ? 1f : 0f,
            F64 = r.Y > 18 ? 1d : 0d,
        }).ToDataFrame();
        Assert.Equal(
            ["f64", "i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "f32", "f64"],
            typed.ColumnNames.Select(name => typed[name].DataType.ToString()));
        Assert.Equal(ulong.MaxValue, typed["U64"].GetValue<ulong>(1));
    }

    [Fact]
    public void Constant_Columns_Have_Their_Type()
    {
        using var df = DataFrame.FromRows(Rows);
        using var typed = df.AsQueryable<LtRow>().Select(r => new { r.Y, I16 = (short)1, I64 = 1L, U8 = (byte)1, F32 = 1f }).ToDataFrame();
        Assert.Equal(["f64", "i16", "i64", "u8", "f32"], typed.ColumnNames.Select(name => typed[name].DataType.ToString()));
    }

    [Fact]
    public void Arithmetic_On_Literals_Is_In_Their_Type()
    {
        AssertMatches(q => q.Select(r => new { r.Y, V = (r.Y > 18 ? 2_000_000_000L : 1L) * 3L }));
        AssertMatches(q => q.Select(r => new { r.Y, V = (double)((r.Y > 18 ? 1f : 0f) / 3f) }));
        AssertMatches(q => q.Select(r => new { r.Y, V = r.N * 3L, W = r.F * 0.98f }));
    }

    [Fact]
    public void Sums_Of_Long_Literals_Do_Not_Overflow_Int32()
    {
        using var df = DataFrame.FromRows(Rows);
        Assert.Equal(4_000_000_001L, df.AsQueryable<LtRow>().Sum(r => r.Y > 18 ? 2_000_000_000L : 1L));
        AssertMatches(q => q.GroupBy(r => r.Key).OrderBy(g => g.Key)
            .Select(g => new { g.Key, Sum = g.Sum(r => r.Y > 18 ? 2_000_000_000L : 1L), Max = g.Max(r => r.Y > 18 ? (short)7 : (short)1) }));
    }

    [Fact]
    public void Comparisons_With_Literals_Are_Unchanged()
    {
        AssertMatches(q => q.Where(r => r.F > 0.1f));
        AssertMatches(q => q.Where(r => r.F > 0.1));
        AssertMatches(q => q.Where(r => r.N >= 2L && r.N != 3L));
    }
}
