using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Kaminari.Sazanami.Tests;

public class ArrowNamesTests
{
    private static Field[] Fields(params string[] names) => [.. names.Select(name => new Field(name, Int32Type.Default, true))];

    /// <summary>A name ignoring case finds a field only where none has it, or the serialized name, exactly.</summary>
    [Theory]
    [InlineData("n", null, 1)]
    [InlineData("N", null, 0)]
    [InlineData("ID", null, 2)]
    [InlineData("missing", "n", 1)]
    [InlineData("missing", "ID", 2)]
    [InlineData("missing", null, -1)]
    public void A_member_is_read_from_the_field_of_its_name(string name, string? serializedName, int expected) =>
        Assert.Equal(expected, ArrowNames.IndexOf(Fields("N", "n", "id"), name, serializedName));
}
