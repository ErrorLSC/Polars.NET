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

    /// <summary>A view of each length: the length, then the bytes and zeros, or the first four, the buffer and the offset.</summary>
    [Fact]
    public void AView_HoldsTheBytesOrWhereTheyAre()
    {
        byte[] text = [.. Enumerable.Range(0, 40).Select(static i => (byte)(0xF1 - 5 * i))];
        Span<byte> expected = stackalloc byte[16];
        for (int length = 0; length <= 30; length++)
        {
            ReadOnlySpan<byte> value = text.AsSpan(3, length);
            expected.Clear();
            BitConverter.TryWriteBytes(expected, length);
            if (length <= 12) value.CopyTo(expected[4..]);
            else
            {
                value[..4].CopyTo(expected[4..]);
                BitConverter.TryWriteBytes(expected[8..], 0x7FFF_FF01);
                BitConverter.TryWriteBytes(expected[12..], int.MaxValue - 2);
            }
            Int128 view = NativeBinaryViewBuilder.View(value, 0x7FFF_FF01, int.MaxValue - 2);
            Assert.Equal(expected.ToArray(), System.Runtime.InteropServices.MemoryMarshal.AsBytes(new ReadOnlySpan<Int128>(in view)).ToArray());
        }
    }
}
