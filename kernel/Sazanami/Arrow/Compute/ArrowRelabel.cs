using Apache.Arrow;
using Apache.Arrow.Types;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>Arrays under a type that lays the same values out the same way, and names the fields of structs, or marks them, otherwise.</summary>
internal static class ArrowRelabel
{
    /// <summary>The array under <paramref name="type"/>, its own memory: it is not disposed apart from it, and lives no longer. The array itself where no struct is in it.</summary>
    public static IArrowArray Of(IArrowArray array, IArrowType type) => array.Data.DataType is NestedType ? ArrowArrayFactory.BuildArray(Of(array.Data, type)) : array;

    private static ArrayData Of(ArrayData data, IArrowType type)
    {
        IArrowType[] below = type switch
        {
            MapType map => [new StructType([map.KeyField, map.ValueField])],
            NestedType nested => [.. nested.Fields.Select(static f => f.DataType)],
            _ => [],
        };
        return below.Length == 0 ? data : new(type, data.Length, data.NullCount, data.Offset, data.Buffers, [.. data.Children.Select((child, i) => Of(child, below[i]))], data.Dictionary);
    }
}
