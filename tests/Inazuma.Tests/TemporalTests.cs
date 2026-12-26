using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;

namespace Inazuma.Tests;

/// <summary>
/// Dates and times at their edges (the random expressions are of days near 1970): the rows a cast has no value for, the
/// counts of times before 1970 in a coarser unit, a month's last day, and parts of the first and the last day there is.
/// </summary>
public sealed class TemporalTests
{
    private static readonly (string, IArrowType)[] Columns = [("d", Date32Type.Default), ("us", new TimestampType(TimeUnit.Microsecond, (string?)null)), ("ns", new TimestampType(TimeUnit.Nanosecond, (string?)null)), ("i", Int32Type.Default)];

    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Cast(ScalarExpr e, IArrowType type, bool strict = false) => ScalarExpr.NewCast(e, LogicalType.NewArrow(type), strict);

    private static ScalarExpr Fn(ScalarFunction f, IArrowType type, params ScalarExpr[] args) => ScalarExpr.NewFunction(f, ListModule.OfArray(args), LogicalType.NewArrow(type));

    private static LogicalPlan Project(LogicalPlan input, params (string, ScalarExpr)[] columns) => LogicalPlan.NewProject(input, ListModule.OfSeq(columns.Select(static c => Tuple.Create(c.Item1, c.Item2))));

    private static object?[] Row(long? d = null, long? us = null, long? ns = null, long? i = null) => [(BigInteger?)d, (BigInteger?)us, (BigInteger?)ns, (BigInteger?)i];

    private static BigInteger?[] Values(object?[][] rows, ScalarExpr e) => [.. DecimalTests.OnRows(Columns, rows, scan => Project(scan, ("x", e))).Select(static r => (BigInteger?)r[0])];

    private static int Days(int year, int month, int day) => new DateOnly(year, month, day).DayNumber - new DateOnly(1970, 1, 1).DayNumber;

    [Fact]
    public void ADate_WithoutATimeIn64Bits_FailsAStrictCast_AndIsNullOtherwise()
    {
        // 106751 days of nanoseconds are the last that 64 bits hold.
        object?[][] rows = [Row(d: 106_751, i: 1), Row(d: 106_752, i: 2), Row(d: -106_752, i: 3), Row(i: 4), Row(d: -1, i: 5)];
        TimestampType nanoseconds = new(TimeUnit.Nanosecond, (string?)null);
        ScalarExpr Count(bool strict) => Cast(Cast(Col("d"), nanoseconds, strict), Int64Type.Default);
        Assert.Equal([106_751 * 86_400_000_000_000, null, null, null, -86_400_000_000_000], Values(rows, Count(strict: false)));
        var error = Assert.Throws<OverflowException>(() => Values(rows, Count(strict: true)));
        Assert.StartsWith("The date 106752 days from 1970-01-01 has no time in Nanoseconds that 64 bits hold: ", error.Message);
        // On the rows of another branch the cast is not asked for.
        ScalarExpr guarded = ScalarExpr.NewConditional(ScalarExpr.NewBinary(BinaryOp.Gt, Col("i"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(3))), Count(strict: true), ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Int64)));
        Assert.Equal([null, null, null, null, -86_400_000_000_000], Values(rows, guarded));
        // Microseconds hold a thousand times as many days, not every date.
        Assert.Equal([106_751_991 * 86_400_000_000L, null], Values([Row(d: 106_751_991), Row(d: int.MaxValue)], Cast(Cast(Col("d"), new TimestampType(TimeUnit.Microsecond, (string?)null)), Int64Type.Default)));
    }

    [Fact]
    public void ATime_InAnotherUnit_IsTheCountAtOrBeforeIt()
    {
        object?[][] rows = [Row(ns: -1), Row(ns: -1_000), Row(ns: -1_001), Row(ns: 1_999), Row(ns: 0), Row(), Row(ns: long.MinValue)];
        ScalarExpr In(string column, TimeUnit unit, bool strict = false) => Cast(Cast(Col(column), new TimestampType(unit, (string?)null), strict), Int64Type.Default);
        Assert.Equal([-1, -1, -2, 1, 0, null, long.MinValue / 1000 - 1], Values(rows, In("ns", TimeUnit.Microsecond, strict: true)));
        Assert.Equal([-1, -1, -1, 0, 0, null, long.MinValue / 1_000_000_000 - 1], Values(rows, In("ns", TimeUnit.Second)));
        // A finer unit may have no count for it.
        object?[][] wide = [Row(us: long.MaxValue / 1000), Row(us: long.MaxValue / 1000 + 1), Row(us: -5), Row(us: long.MinValue)];
        Assert.Equal([long.MaxValue / 1000 * 1000, null, -5000, null], Values(wide, In("us", TimeUnit.Nanosecond)));
        var error = Assert.Throws<OverflowException>(() => Values(wide, In("us", TimeUnit.Nanosecond, strict: true)));
        Assert.StartsWith($"The time {long.MaxValue / 1000 + 1} Microseconds from 1970-01-01 has no count in Nanoseconds that 64 bits hold: ", error.Message);
    }

    [Fact]
    public void AMonthLater_IsTheSameDay_OrTheMonthsLast()
    {
        object?[][] rows = [Row(d: Days(2023, 1, 31), i: 1), Row(d: Days(2024, 1, 31), i: 1), Row(d: Days(2024, 3, 31), i: -1), Row(d: Days(2023, 12, 15), i: 2), Row(d: Days(2024, 2, 29), i: 12), Row(d: Days(2024, 2, 29), i: 48),
            Row(d: Days(1969, 12, 31), i: -1), Row(d: Days(1, 1, 31), i: -11), Row(d: 5), Row(i: 5), Row(d: Days(2000, 5, 31), i: -4800)];
        ScalarExpr moved = Cast(Fn(ScalarFunction.DtOffsetMonths, Date32Type.Default, Col("d"), Col("i")), Int32Type.Default);
        Assert.Equal([Days(2023, 2, 28), Days(2024, 2, 29), Days(2024, 2, 29), Days(2024, 2, 15), Days(2025, 2, 28), Days(2028, 2, 29), Days(1969, 11, 30), -719_528 + 59, null, null, Days(1600, 5, 31)], Values(rows, moved));
    }

    [Fact]
    public void TheParts_OfTheFirstAndTheLastDay_AndOfTimesBefore1970()
    {
        // The days no year of four digits has, counted as the calendar goes on: June 23 of the year -5877641, July 11 of 5881580.
        object?[][] rows = [Row(d: int.MinValue), Row(d: int.MaxValue), Row(d: -1), Row(d: Days(2024, 12, 31)), Row(d: Days(1900, 3, 1)), Row()];
        BigInteger?[] Part(ScalarFunction f, string column, IArrowType type) => Values(rows, Fn(f, type, Col(column)));
        Assert.Equal([6, 7, 12, 12, 3, null], Part(ScalarFunction.DtMonth, "d", Int8Type.Default));
        Assert.Equal([23, 11, 31, 31, 1, null], Part(ScalarFunction.DtDay, "d", Int32Type.Default));
        Assert.Equal([174, 193, 365, 366, 60, null], Part(ScalarFunction.DtOrdinalDay, "d", Int16Type.Default));
        // 1969-12-31 was a Wednesday, 2024-12-31 a Tuesday, 1900-03-01 a Thursday.
        Assert.Equal([2, 5, 3, 2, 4, null], Part(ScalarFunction.DtWeekday, "d", Int8Type.Default));
        Assert.Equal([0, 0, 0, 0, 0, null], Part(ScalarFunction.DtHour, "d", Int8Type.Default));
        // Half a second before 1970 is in its last second.
        rows = [Row(us: -500_000), Row(us: -86_400_000_001), Row(us: 3_723_000_000), Row(ns: 1)];
        Assert.Equal([23, 23, 1, null], Part(ScalarFunction.DtHour, "us", Int8Type.Default));
        Assert.Equal([59, 59, 2, null], Part(ScalarFunction.DtMinute, "us", Int8Type.Default));
        Assert.Equal([59, 59, 3, null], Part(ScalarFunction.DtSecond, "us", Int32Type.Default));
        Assert.Equal([31, 30, 1, null], Part(ScalarFunction.DtDay, "us", Int8Type.Default));
        Assert.Equal([Days(1969, 12, 31), Days(1969, 12, 30), 0, null], Values(rows, Cast(Fn(ScalarFunction.DtDate, Date32Type.Default, Col("us")), Int32Type.Default)));
    }

    [Fact]
    public void ADay_ThatNoDateCounts_IsNull_AndFailsAStrictCast()
    {
        (string, IArrowType)[] columns = [("s", new TimestampType(TimeUnit.Second, (string?)null)), ("d", Date32Type.Default), ("i", Int32Type.Default)];
        long last = (int.MaxValue + 1L) * 86_400 - 1; // the last second of the last day
        object?[][] rows = [[(BigInteger)last, (BigInteger)int.MaxValue, (BigInteger)1], [(BigInteger)(last + 1), (BigInteger)(int.MaxValue - 30), (BigInteger)1], [(BigInteger)long.MinValue, (BigInteger)int.MinValue, (BigInteger)(-1)], [null, (BigInteger)0, (BigInteger)int.MaxValue]];
        BigInteger?[] Of(ScalarExpr e) => [.. DecimalTests.OnRows(columns, rows, scan => Project(scan, ("x", Cast(e, Int32Type.Default)))).Select(static r => (BigInteger?)r[0])];
        Assert.Equal([int.MaxValue, null, null, null], Of(Cast(Col("s"), Date32Type.Default)));
        Assert.Equal([int.MaxValue, null, null, null], Of(Fn(ScalarFunction.DtDate, Date32Type.Default, Col("s"))));
        var error = Assert.Throws<OverflowException>(() => Of(Cast(Col("s"), Date32Type.Default, strict: true)));
        Assert.StartsWith($"The time {last + 1} Seconds from 1970-01-01 is on a day no date counts in 32 bits: ", error.Message);
        // A month after the last days there are, and before the first.
        Assert.Equal([null, int.MaxValue, null, null], Of(Fn(ScalarFunction.DtOffsetMonths, Date32Type.Default, Col("d"), Col("i"))));
    }
}
