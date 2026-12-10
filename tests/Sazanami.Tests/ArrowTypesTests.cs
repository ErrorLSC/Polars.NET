using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Sazanami.Tests;

/// <summary>The scale of each time unit: nanoseconds in one, and how many make a second; the item of a list of any layout.</summary>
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

    [Fact]
    public void ListItem_IsTheItemFieldOfEveryListLayout_AndNullElsewhere()
    {
        var item = new Field("element", new StructType([new Field("a", Int32Type.Default, true)]), true);
        IArrowType[] lists = [new ListType(item), new LargeListType(item), new ListViewType(item), new LargeListViewType(item), new FixedSizeListType(item, 3)];
        foreach (IArrowType list in lists) Assert.Same(item, ArrowTypes.ListItem(list));
        var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
        IArrowType[] others = [Int32Type.Default, StringType.Default, (StructType)item.DataType, map, new DictionaryType(Int32Type.Default, StringType.Default, false)];
        foreach (IArrowType other in others) Assert.Null(ArrowTypes.ListItem(other));
    }
}
