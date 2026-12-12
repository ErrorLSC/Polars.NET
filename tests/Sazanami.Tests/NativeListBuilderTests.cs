using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;

namespace Sazanami.Tests;

/// <summary><see cref="NativeListBuilder.AppendLists"/>: offsets from lengths, and lists past 2^31 items in a batch refused.</summary>
public class NativeListBuilderTests
{
    [Fact]
    public void AppendLists_lays_out_offsets_and_refuses_more_than_two_to_the_31_items()
    {
        var type = new ListType(Int32Type.Default);
        using (var builder = (NativeListBuilder)NativeColumnBuilder.Create(type))
        {
            builder.AppendLists([2, 0, 3], [1, 0, 1]);
            builder.AppendLists([1]);
            Assert.Equal(6, builder.ItemCount);
            Assert.Equal(4, builder.Length);
        }
        using (var builder = (NativeListBuilder)NativeColumnBuilder.Create(type))
        {
            builder.AppendLists([5]);
            var e = Assert.Throws<InvalidOperationException>(() => builder.AppendLists([int.MaxValue - 10, 3, 3]));
            Assert.Contains("more than 2^31 items", e.Message);
        }
    }
}
