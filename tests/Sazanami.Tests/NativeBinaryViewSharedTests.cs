using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;

namespace Sazanami.Tests;

/// <summary>
/// A block shared as a data buffer of views (a dictionary's bytes): added once per batch, not copied; every batch built
/// over it keeps it, a builder let go without building lets its reference go, and the memory goes with the last of the
/// batches and its maker.
/// </summary>
public class NativeBinaryViewSharedTests
{
    [Fact]
    public unsafe void A_shared_block_lives_while_a_batch_or_its_maker_holds_it()
    {
        byte[] text = "an entry longer than twelve bytes"u8.ToArray();
        var block = new SharedBlock(text.Length);
        text.CopyTo(new Span<byte>(block.Pointer, text.Length));
        var arrays = new StringViewArray[2];
        for (int i = 0; i < arrays.Length; i++)
        {
            using var builder = new NativeBinaryViewBuilder(StringViewType.Default);
            int buffer = builder.AddShared(block, text.Length);
            Assert.Equal(0, buffer);
            Assert.Equal(buffer, builder.AddShared(block, text.Length)); // added again: the same buffer
            builder.AppendViewSlots(1)[0] = NativeBinaryViewBuilder.View(text, buffer, 0);
            builder.Append("inline"u8);
            arrays[i] = (StringViewArray)builder.ExportArray();
            Assert.Equal(3, arrays[i].Data.Buffers.Length); // validity, views, the block
        }
        Assert.True(arrays[0].Data.Buffers[2].Span == arrays[1].Data.Buffers[2].Span, "the batches share the block's bytes");
        using (var abandoned = new NativeBinaryViewBuilder(StringViewType.Default)) abandoned.AddShared(block, text.Length);
        block.Release(); // the maker's reference
        Assert.False(block.IsFreed);
        arrays[0].Dispose();
        Assert.False(block.IsFreed);
        Assert.Equal(["an entry longer than twelve bytes", "inline"], [arrays[1].GetString(0), arrays[1].GetString(1)]);
        arrays[1].Dispose();
        Assert.True(block.IsFreed);
    }
}
