using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using ArrowStruct = Apache.Arrow.Types.StructType;

namespace Seseragi.Lakehouse.Tests;

public class DataFilesTests
{
    private static StructField Field(string name, DeltaType type, bool nullable) => new() { Name = name, Type = type, Nullable = nullable };

    private static StructArray Record(string child, IArrowArray values, params bool[] present)
    {
        var bits = new ArrowBuffer.BitmapBuilder().AppendRange(present);
        return new(new ArrowStruct([new(child, values.Data.DataType, true)]), present.Length, [values], bits.Build(PooledArrowAllocator.Instance), present.Count(static p => !p));
    }

    /// <summary>A null is one too many only where all the structs around it are there, however deep it lies.</summary>
    [Fact]
    public void NullInside_LooksWhereTheStructsAre()
    {
        StructField a = Field("a", new StructType([Field("b", new StructType([Field("c", new PrimitiveType(PrimitiveType.Integer), false)]), true)]), true);
        // Row 0 has a value, row 1 has no `a` (its `b` says it is there all the same), row 2 no `b`.
        using Int32Array values = new Int32Array.Builder().Append(1).AppendNull().AppendNull().Build(PooledArrowAllocator.Instance);
        Assert.Null(DataFiles.NullInside(Record("b", Record("c", values, true, true, false), true, false, true), a));
        Assert.Equal("a.b.c", DataFiles.NullInside(Record("b", Record("c", values, true, true, false), true, true, true), a));
        Assert.Equal("a", DataFiles.NullInside(Record("b", Record("c", values, true, true, false), true, false, true), Field("a", a.Type, false)));
    }
}
