using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Sazanami.Tests;

/// <summary>Fields made from others keep what they are not asked to change: name, nullability, metadata.</summary>
public class ArrowFieldsTests
{
    private static readonly Field Source = new("a", Int64Type.Default, false, [new("k", "v"), new("m", "old")]);

    [Fact]
    public void Retyped_KeepsNameNullabilityAndMetadata()
    {
        Field field = ArrowFields.Retyped(Source, StringViewType.Default);
        Assert.Equal(("a", ArrowTypeId.StringView, false), (field.Name, field.DataType.TypeId, field.IsNullable));
        Assert.Equal(Source.Metadata.OrderBy(m => m.Key), field.Metadata.OrderBy(m => m.Key));
    }

    [Fact]
    public void Marked_SetsItsEntry_KeepingTheOthers()
    {
        Field field = ArrowFields.Marked(Source, StringViewType.Default, "m");
        Assert.Equal(("a", ArrowTypeId.StringView, false), (field.Name, field.DataType.TypeId, field.IsNullable));
        Assert.Equal([new("k", "v"), new("m", "")], field.Metadata.OrderBy(m => m.Key));
        Assert.Equal([new("n", "1")], ArrowFields.Marked(new Field("b", Int64Type.Default, true), Int64Type.Default, "n", "1").Metadata);
        Assert.Equal("old", Source.Metadata["m"]); // the source is not changed
    }
}
