using System.Globalization;
using System.Linq.Expressions;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>Times and lengths of time in LINQ: added, moved by months of a column, the parts of a second, and as .NET's text.</summary>
public sealed class TimeArithmeticTests
{
    public sealed record Moment(DateTime At, DateTime Other, DateTimeOffset Instant, DateOnly Day, TimeOnly Time, TimeSpan Length, TimeSpan Second, int Months);

    // (Microseconds on both sides of 1970, the ends of months, more rows than a vector has.)
    private static readonly Moment[] s_rows = [.. Enumerable.Range(0, 19).Select(static i =>
    {
        DateTime at = new DateTime(1969, 12, 31, 23, 59, 59).AddMonths(i - 9).AddMicroseconds(i * 123_457L);
        return new Moment(at, new DateTime(1970, 1, 31).AddDays(i * 29), new(at.AddHours(i * 31), TimeSpan.Zero), new DateOnly(2024, 1, 31).AddDays(i * 29), new TimeOnly(i, i * 3, i * 2, i * 50, i * 41),
            TimeSpan.FromMicroseconds((i - 9) * 98_765_432_101L), TimeSpan.FromMinutes(7 * i - 60), (i - 9) * 7);
    })];

    private static void AreDotNets<T>(Expression<Func<Moment, T>> of) => Assert.Equal(s_rows.Select(of.Compile()), s_rows.AsQuery().Select(of).ToList());

    [Fact]
    public void TimesAndLengths_AreAdded()
    {
        AreDotNets(static x => new { A = x.At + x.Length, B = x.At.Subtract(x.Length), C = x.Instant - x.Length, D = x.Instant + TimeSpan.FromHours(3) });
        AreDotNets(static x => new { A = x.Length + x.Second, B = x.Length.Subtract(x.Second), C = -x.Length, D = x.Length.Duration() });
        // The time between two times is a length, whatever is made of it.
        AreDotNets(static x => new { A = x.At - x.Other + x.Length, B = x.At - (x.At - x.Other), C = -(x.At - x.Other), D = (x.At - x.Other).Duration() });
        Assert.Equal(s_rows.Where(static x => x.At + x.Length > x.Other).Select(static x => x.Months), s_rows.AsQuery().Where(static x => x.At + x.Length > x.Other).Select(static x => x.Months).ToList());
    }

    public sealed record Bounds(DateTime At, TimeSpan Length, TimeSpan? Missing);

    /// <summary>Where .NET throws there is null, and nothing wraps.</summary>
    [Fact]
    public void BeyondDotNetsRange_IsNull()
    {
        Bounds[] rows = [new(DateTime.MaxValue, TimeSpan.FromMicroseconds(1), null), new(DateTime.MinValue, TimeSpan.FromMicroseconds(-1), null), new(DateTime.UnixEpoch, TimeSpan.MaxValue, TimeSpan.Zero), new(DateTime.UnixEpoch, TimeSpan.Zero, TimeSpan.Zero)];
        DateTime epoch = DateTime.UnixEpoch;
        Assert.Equal([(null, null), (null, null), (null, epoch), (epoch, epoch)], rows.AsQuery().Select(static x => new ValueTuple<DateTime?, DateTime?>(x.At + x.Length, x.At + x.Missing)).ToList());
        TimeSpan most = TimeSpan.FromTicks(TimeSpan.MaxValue.Ticks / 10 * 10), one = TimeSpan.FromMicroseconds(1);
        Assert.Equal([(one * 2, -one), (TimeSpan.Zero, one), (null, -most), (one, TimeSpan.Zero)], rows.AsQuery().Select(x => new ValueTuple<TimeSpan?, TimeSpan?>(x.Length + one, -x.Length)).ToList());
    }

    /// <summary>Units that differ meet in microseconds: none is taken for the other's.</summary>
    [Fact]
    public void OfOtherUnits_AreConverted()
    {
        Schema schema = new([new("At", new TimestampType(TimeUnit.Millisecond, (string?)null), true), new("Other", new TimestampType(TimeUnit.Second, (string?)null), true), new("Length", DurationType.Nanosecond, true), new("Second", DurationType.Second, true)], null);
        using RecordBatch batch = new(schema, [.. schema.FieldsList.Select(static (f, i) => ArrowArrayFactory.BuildArray(new ArrayData(f.DataType, 1, 0, 0, [ArrowBuffer.Empty, new(MemoryMarshal.AsBytes<long>([((long[])[1_500, 60, -2_500, 7])[i]]).ToArray())])))], 1);
        using DataFrame frame = DataFrame.FromArrow(schema, [batch]);
        var found = frame.As<Stored>().Select(static x => new { A = x.At + x.Length, B = x.At - x.Other, C = x.Length + x.Second, D = -x.Second }).Single();
        Assert.Equal((DateTime.UnixEpoch.AddMicroseconds(1_499_998), TimeSpan.FromSeconds(-58.5), TimeSpan.FromMicroseconds(6_999_998), TimeSpan.FromSeconds(-7)), (found.A, found.B, found.C, found.D));
    }

    public sealed record Stored(DateTime At, DateTime Other, TimeSpan Length, TimeSpan Second);

    [Fact]
    public void MonthsOfAColumn_KeepTheDay_OrTakeTheMonthsLast()
    {
        AreDotNets(static x => new { A = x.At.AddMonths(x.Months), B = x.Day.AddMonths(x.Months), C = x.Instant.AddMonths(x.Months), D = x.Instant.AddMonths(1) });
        AreDotNets(static x => new { A = x.At.AddYears(x.Months), B = x.Day.AddYears(x.Months), C = x.Instant.AddYears(x.Months) });
        (DateTime, int)[] ends = [(new(9999, 12, 31), 1), (new(1, 1, 1), -1), (new(2024, 1, 31), int.MaxValue), (new(2024, 1, 31), int.MinValue), (new(2024, 1, 31), 1)];
        Assert.Equal([null, null, null, null, new DateTime(2024, 2, 29)], ends.AsQuery().Select(static x => (DateTime?)x.Item1.AddMonths(x.Item2)).ToList());
    }

    [Fact]
    public void PartsOfASecond_AreDotNets() => AreDotNets(static x => new
    {
        A = x.At.Millisecond, B = x.At.Microsecond, C = x.At.Nanosecond, D = x.Instant.Millisecond, E = x.Instant.Microsecond, I = x.Instant.Nanosecond, F = x.Time.Millisecond, G = x.Time.Microsecond, H = x.Time.Nanosecond,
    });

    [Fact]
    public void Texts_AreDotNets()
    {
        CultureInfo plain = CultureInfo.InvariantCulture;
        AreDotNets(x => new { A = x.Time.ToString(plain), B = x.Time.ToString("O", plain), C = x.Time.ToString("h:mm:ss.FFF tt", plain), D = x.Time.ToString("%H", plain), E = x.Time.ToString("r", plain) });
        AreDotNets(x => new { A = x.Instant.ToString(plain), B = x.Instant.ToString("O", plain), C = x.Instant.ToString("u", plain), D = x.Instant.ToString("R", plain), E = x.Instant.ToString("dd MMM yyyy HH:mm z K", plain) });
        // One letter of a custom format is no standard format.
        AreDotNets(x => new { A = x.At.ToString("%d", plain), B = x.At.ToString("%dd", plain), C = x.At.ToString("O", plain), D = x.At.ToString("dff", plain) });
        AreDotNets(static x => new { A = x.Instant.ToString(), B = x.Time.ToString(), C = $"{x.Instant} {x.Time}" });
    }

    [Fact]
    public void AnInstantOfAnOffset_IsNullWhereDotNetThrows()
    {
        AreDotNets(static x => new DateTimeOffset(x.At, x.Second));
        (DateTime, TimeSpan)[] rows = [(DateTime.UnixEpoch, TimeSpan.FromHours(14)), (DateTime.UnixEpoch, TimeSpan.FromMinutes(841)), (DateTime.UnixEpoch, TimeSpan.FromSeconds(90)), (DateTime.MinValue, TimeSpan.FromHours(1))];
        Assert.Equal([DateTimeOffset.UnixEpoch.AddHours(-14), null, null, null], rows.AsQuery().Select(static x => (DateTimeOffset?)new DateTimeOffset(x.Item1, x.Item2)).ToList());
    }
}
