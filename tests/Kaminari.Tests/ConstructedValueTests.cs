using System.Globalization;
using System.Linq.Expressions;
using Kaminari.Inazuma;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>Checked arithmetic, bits turned round, values made by constructors or read of texts, and enums as texts, each against LINQ to Objects.</summary>
public sealed class ConstructedValueTests
{
    private static void Same<TRow, T>(TRow[] rows, Expression<Func<TRow, T>> of) => Assert.Equal(rows.AsQueryable().Select(of).ToList(), rows.AsQuery().Select(of).ToList());

    /// <summary>The same, null on the rows where .NET throws.</summary>
    private static void SameOrNull<TRow, T>(TRow[] rows, Expression<Func<TRow, T>> of) where T : struct
    {
        Func<TRow, T> each = of.Compile();
        Assert.Equal([.. rows.Select(OrNull)], rows.AsQuery().Select(Expression.Lambda<Func<TRow, T?>>(Expression.Convert(of.Body, typeof(T?)), of.Parameters)).ToList());

        T? OrNull(TRow row)
        {
            try
            {
                return each(row);
            }
            catch (Exception e) when (e is ArgumentException or FormatException or OverflowException)
            {
                return null;
            }
        }
    }

    private sealed record Numbers(sbyte I8, byte U8, short I16, ushort U16, int I, uint U, long L, ulong UL, int? Maybe, double D, decimal M, TimeSpan Span);

    private static readonly Numbers[] s_numbers =
    [
        new(sbyte.MinValue, 0, short.MinValue, 0, int.MinValue, 0, long.MinValue, 0, null, -0.5, -1.25m, TimeSpan.Zero),
        new(-1, 7, -1, 7, -1, 7, -1, 7, 3, 2.5, 3.5m, TimeSpan.FromHours(3)),
        new(sbyte.MaxValue, byte.MaxValue, short.MaxValue, ushort.MaxValue, int.MaxValue, uint.MaxValue, long.MaxValue, ulong.MaxValue, 0, 1e300, 7, TimeSpan.FromDays(-3)),
    ];

    [Fact]
    public void Complement_TurnsEveryBitRound()
    {
        Same(s_numbers, static x => new { A = ~x.I8, B = ~x.U8, C = ~x.I16, D = ~x.U16, E = ~x.I, F = ~x.U, G = ~x.L, H = ~x.UL, N = ~x.Maybe, T = !(x.I > 0) });
        ParameterExpression row = Expression.Parameter(typeof(Numbers), "x");
        Same(s_numbers, Of<byte>(nameof(Numbers.U8)));
        Same(s_numbers, Of<short>(nameof(Numbers.I16)));
        Same(s_numbers, Of<ulong>(nameof(Numbers.UL)));

        Expression<Func<Numbers, T>> Of<T>(string member) => Expression.Lambda<Func<Numbers, T>>(Expression.OnesComplement(Expression.Property(row, member)), row);
    }

    [Fact]
    public void CheckedArithmetic_IsArithmetic_WhereNothingOverflows() => Same(s_numbers, static x => checked(new
    {
        A = x.D + 1, B = x.D * 1e300, C = -x.D, D = x.M - 0.5m, E = x.M * 2, F = x.Span + TimeSpan.FromHours(1), G = (x.UL / 2) * 2, H = x.U - x.U / 2, I = -(long)x.I, J = x.I16 * x.I16, K = x.Maybe + 1,
    }));

    [Fact]
    public void CheckedArithmetic_FailsTheQuery_OnARowThatIsReachedAlone()
    {
        Fails(static x => checked(x.UL * x.UL) > 0);
        Fails(static x => checked(x.UL + 1) > 0);
        Fails(static x => checked(x.U - 1) > 0);
        Same(s_numbers, static x => x.UL < 100 ? checked(x.UL * x.UL) : 1);
        Same(s_numbers, static x => x.UL < 100 && checked(x.UL * x.UL) > 1);
        // F#'s checked operators are of the narrow types themselves.
        ParameterExpression row = Expression.Parameter(typeof(Numbers), "x");
        Expression small = Expression.Property(row, nameof(Numbers.I16));
        Fails(Expression.Lambda<Func<Numbers, bool>>(Expression.Equal(Expression.MultiplyChecked(small, small), small), row));
        Fails(Expression.Lambda<Func<Numbers, bool>>(Expression.Equal(Expression.NegateChecked(small), small), row));

        static void Fails(Expression<Func<Numbers, bool>> of)
        {
            Assert.Throws<OverflowException>(() => s_numbers.AsQueryable().Select(of).ToList());
            Assert.ThrowsAny<OverflowException>(() => s_numbers.AsQuery().Select(of).ToList());
        }
    }

    [Fact]
    public void ADecimal_IsMadeOfNumbersAndOfItsParts()
    {
        Same(s_numbers, static x => new { A = new decimal(x.I), B = new decimal(x.U), C = new decimal(x.L), D = new decimal(x.UL) });
        SameOrNull((double[])[0.125, -2.5, 1e10, -0.0, double.NaN, double.PositiveInfinity], static x => new decimal(x));
        SameOrNull((float[])[0.125f, -2.5f, float.NaN], static x => new decimal(x));
        Parts[] parts = [new(5, 0, 0, false, 2), new(-1, -1, 0, true, 3), new(7, 0, 0, true, 18), new(1, 0, 0, false, 29)];
        SameOrNull(parts, static x => new decimal(x.Low, x.Middle, x.High, x.IsNegative, x.Scale));
        Assert.ThrowsAny<Exception>(static () => ((Parts[])[new(0, 0, int.MaxValue, false, 0)]).AsQuery().Select(static x => new decimal(x.Low, x.Middle, x.High, x.IsNegative, x.Scale)).ToList());
    }

    private sealed record Parts(int Low, int Middle, int High, bool IsNegative, byte Scale);

    private sealed record Moment(int Month, int Hour, int Milli, long Ticks, TimeSpan Offset);

    private static readonly Moment[] s_moments =
        [new(2, 23, 999, new DateTime(2024, 2, 29, 1, 2, 3).Ticks, TimeSpan.FromHours(-5)), new(13, 1, 0, -1, TimeSpan.FromHours(15)), new(12, 24, 5, long.MaxValue, TimeSpan.FromSeconds(1)), new(6, 0, 1000, 0, TimeSpan.Zero)];

    [Fact]
    public void ADateTime_IsMadeOfItsParts_WhateverItsKind()
    {
        SameOrNull(s_moments, static x => new DateTime(2024, x.Month, 29, x.Hour, 4, 5, DateTimeKind.Utc));
        SameOrNull(s_moments, static x => new DateTime(2024, x.Month, 28, x.Hour, 4, 5, x.Milli, DateTimeKind.Local));
        SameOrNull(s_moments, static x => new DateTime(2024, x.Month, 28, x.Hour, 4, 5, x.Milli, 7, DateTimeKind.Unspecified));
        SameOrNull(s_moments, static x => new DateTime(x.Ticks, DateTimeKind.Utc));
        SameOrNull(s_moments, static x => new DateTime(new DateOnly(2024, x.Month, 1), new TimeOnly(x.Hour, 30), DateTimeKind.Utc));
    }

    [Fact]
    public void ADateTimeOffset_IsMadeOfItsPartsAndItsOffset()
    {
        TimeSpan tokyo = TimeSpan.FromHours(9);
        SameOrNull(s_moments, x => new DateTimeOffset(2024, x.Month, 29, x.Hour, 4, 5, x.Milli, tokyo));
        SameOrNull(s_moments, static x => new DateTimeOffset(2024, x.Month, 28, x.Hour, 4, 5, x.Milli, 7, x.Offset));
        SameOrNull(s_moments, static x => new DateTimeOffset(x.Ticks, x.Offset));
        SameOrNull(s_moments, static x => new DateTimeOffset(new DateOnly(2024, x.Month, 1), new TimeOnly(x.Hour, 30), x.Offset));
        DateTimeOffset[] instants = [new(2024, 1, 2, 3, 4, 5, TimeSpan.Zero), new(2024, 7, 2, 3, 4, 5, TimeSpan.Zero)];
        Same(instants, static x => new { x.LocalDateTime, x.TotalOffsetMinutes });
    }

    private sealed record Coded(string Text, byte[] Bytes, int A, short B, byte C, char First, int Start, Guid Id);

    private static readonly Coded[] s_coded =
    [
        new("47183823-2574-4bfd-b411-99ed177d3e43", Guid.Parse("47183823-2574-4bfd-b411-99ed177d3e43").ToByteArray(), -1, -2, 200, 'é', 1, Guid.Parse("01926d3e-7b4a-7c00-8a5b-0123456789ab")),
        new(" {47183823-2574-4BFD-B411-99ED177D3E43} ", [1, 2], int.MaxValue, 0, 0, 'z', 40, Guid.Empty),
        new("4718382325744bfdb41199ed177d3e43", [], 0, 7, 255, '漢', -1, Guid.AllBitsSet),
        new("no Guid", new byte[17], 1, 2, 3, ' ', 0, new(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)),
    ];

    [Fact]
    public void AGuid_IsMadeOfATextOfBytesAndOfItsParts()
    {
        SameOrNull(s_coded, static x => new Guid(x.Text));
        SameOrNull(s_coded, static x => Guid.Parse(x.Text));
        SameOrNull(s_coded, static x => Guid.ParseExact(x.Text, "N"));
        SameOrNull(s_coded, static x => new Guid(x.Bytes));
        Same(s_coded, static x => new Guid(x.A, x.B, 3, x.C, 5, 6, 7, 8, 9, 10, 11));
        Same(s_coded, static x => new { x.Id.Version, x.Id.Variant });
        Assert.Equal(s_coded[0].Id, s_coded.AsQuery().Where(static x => x.Id == new Guid("01926d3e-7b4a-7c00-8a5b-0123456789ab")).Select(static x => x.Id).Single());
    }

    [Fact]
    public void AText_IsMadeOfCharacters()
    {
        char[] letters = ['a', 'b', 'c'];
        Same(s_coded, static x => new string(x.Text.ToCharArray()));
        Same(s_coded, static x => new string(x.Text.Take(5).ToArray()));
        Same(s_coded, static x => new string(x.Text.TakeLast(x.Start).ToArray()));
        Same(s_coded, static x => new string(x.Text.Reverse().ToArray()));
        Same(s_coded, static x => new string(new[] { x.First, '-', x.First }));
        Assert.Equal(["4é", " z", "4漢", "n "], s_coded.AsQuery().Select(static x => new string(new[] { x.Text[0], x.First })).ToList());
        Assert.Equal((string?[])["bc", null, null, "ab"], s_coded.AsQuery().Select(x => new string(letters, x.Start, 2)).ToList());
    }

    [Fact]
    public void TextsAreReadAsInstantsAndSpans()
    {
        string[] instants = ["2024-02-29T12:00:00+09:00", "2024-02-29 12:00", "02/29/2024 1:00 PM -05:30", "no time", ""];
        SameOrNull(instants, static x => DateTimeOffset.Parse(x, CultureInfo.InvariantCulture));
        SameOrNull(instants, static x => DateTimeOffset.Parse(x, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal));
        SameOrNull(instants, static x => DateTimeOffset.ParseExact(x, "yyyy-MM-ddTHH:mm:sszzz", CultureInfo.InvariantCulture));
        string[] spans = ["1:02:03", "-3.04:05:06.789", "7", "25:00", "1:02:03,5", "no time"];
        CultureInfo german = CultureInfo.GetCultureInfo("de-DE");
        SameOrNull(spans, static x => TimeSpan.Parse(x));
        SameOrNull(spans, x => TimeSpan.Parse(x, german));
        SameOrNull(spans, static x => TimeSpan.ParseExact(x, @"h\:mm\:ss", CultureInfo.InvariantCulture, TimeSpanStyles.AssumeNegative));
    }

    private enum Size : byte { Small = 1, Medium = 2, Large = 3, Huge = 200 }

    [Flags]
    private enum Marks : long { None = 0, A = 1, B = 2, Last = long.MinValue }

    private sealed record Named(string Text, Size Size, Size? Maybe, Marks Marks);

    private static readonly Named[] s_named =
    [
        new("Small", Size.Small, null, Marks.A), new(" Huge ", Size.Huge, Size.Small, Marks.None), new("medium", Size.Large, Size.Large, Marks.A | Marks.B), new("3", Size.Medium, null, Marks.Last),
        new("Small, Medium", Size.Small, null, Marks.B), new("+2", Size.Small, null, Marks.B), new("A, b", Size.Small, null, Marks.B), new("Last,A", Size.Small, null, Marks.B), new("300", Size.Small, null, Marks.B),
        new("", Size.Small, null, Marks.B), new("A,", Size.Small, null, Marks.B), new(",", Size.Small, null, Marks.B),
    ];

    [Fact]
    public void AnEnum_IsReadOfATextAsDotNetReadsIt()
    {
        SameOrNull(s_named, static x => Enum.Parse<Size>(x.Text));
        SameOrNull(s_named, static x => Enum.Parse<Size>(x.Text, true));
        SameOrNull(s_named, static x => (Size)Enum.Parse(typeof(Size), x.Text, true));
        SameOrNull(s_named, static x => Enum.Parse<Marks>(x.Text));
        SameOrNull(s_named, static x => Enum.Parse<Marks>(x.Text, true));
        // No member has the number: the column has no name for it.
        Assert.ThrowsAny<Exception>(static () => ((Named[])[new("77", default, null, default)]).AsQuery().Select(static x => Enum.Parse<Size>(x.Text)).ToList());
    }

    [Fact]
    public void AnEnum_IsComparedAndWrittenAsDotNetDoes()
    {
        Same(s_named, static x => new { A = x.Size.CompareTo(Size.Medium) < 0, B = x.Size.Equals(Size.Huge), C = Size.Large.CompareTo(x.Size) > 0 });
        Same(s_named, static x => new { A = x.Size.ToString("X"), B = x.Size.ToString("x"), C = x.Size.ToString("D"), D = x.Size.ToString("F"), E = x.Size.ToString("g") });
        Same(s_named, static x => new { A = x.Marks.ToString("X"), B = x.Marks.ToString("D") });
    }
}
