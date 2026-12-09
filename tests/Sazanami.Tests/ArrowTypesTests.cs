using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Sazanami.Tests;

/// <summary>The scale of each time unit: nanoseconds in one, and how many make a second.</summary>
public class ArrowTypesTests
{
    [Theory]
    [InlineData(TimeUnit.Second, 1_000_000_000L, 1L)]
    [InlineData(TimeUnit.Millisecond, 1_000_000L, 1_000L)]
    [InlineData(TimeUnit.Microsecond, 1_000L, 1_000_000L)]
    [InlineData(TimeUnit.Nanosecond, 1L, 1_000_000_000L)]
    public void TimeUnits_ScaleAsTheirNamesSay(TimeUnit unit, long nanosPerUnit, long unitsPerSecond)
    {
        Assert.Equal(nanosPerUnit, ArrowTypes.NanosPerUnit(unit));
        Assert.Equal(unitsPerSecond, ArrowTypes.UnitsPerSecond(unit));
        Assert.Equal(1_000_000_000L, ArrowTypes.NanosPerUnit(unit) * ArrowTypes.UnitsPerSecond(unit));
    }
}
