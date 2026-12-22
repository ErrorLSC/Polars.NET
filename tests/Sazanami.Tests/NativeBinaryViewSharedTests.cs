using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Blocks;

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

    /// <summary>A batch of strings, each longer than a view holds, and its views and buffer as a block gives them.</summary>
    private static StringViewArray Strings(int from, int count)
    {
        using NativeBinaryViewBuilder builder = new(StringViewType.Default);
        for (int i = 0; i < count; i++) builder.AppendUtf8($"a string of its own, number {from + i}");
        return (StringViewArray)builder.ExportArray();
    }

    private static NativeMemoryOwner OwnerOf(ArrowBuffer buffer) =>
        MemoryMarshal.TryGetMemoryManager(buffer.Memory, out NativeBufferMemory? memory) ? memory.Owner : throw new InvalidOperationException("Not native memory.");

    /// <summary>Views taken over with their memory outlive the array they came from; taken over by copy they do not hold it.</summary>
    [Fact]
    public void ViewsAppended_HoldTheirBuffer_OrCopyIt()
    {
        foreach (bool share in (bool[])[true, false])
        {
            using NativeBinaryViewBuilder builder = new(StringViewType.Default);
            using BlockScratch scratch = new();
            StringViewArray result;
            NativeMemoryOwner owner;
            using (ArrowBlocks blocks = new())
            {
                using StringViewArray source = Strings(0, 100);
                owner = OwnerOf(source.Data.Buffers[2]);
                blocks.Open([source], views: true);
                ColumnBlock first = blocks.Block(0, 0, 10, scratch), last = blocks.Block(0, 90, 10, scratch);
                builder.AppendViews(first.As<Int128>(), default, first.DataBuffers, share);
                builder.Append("a value of the builder's own, between the two"u8);
                // A buffer held already is shared whatever is asked for.
                builder.AppendViews(last.As<Int128>(), default, last.DataBuffers, share: false);
            }
            result = (StringViewArray)builder.ExportArray();
            Assert.Equal(!share, owner.IsFreed);
            Assert.Equal([.. Enumerable.Range(0, 10).Select(static i => $"a string of its own, number {i}"), "a value of the builder's own, between the two",
                .. Enumerable.Range(90, 10).Select(static i => $"a string of its own, number {i}")], Enumerable.Range(0, 21).Select(i => result.GetString(i)));
            Assert.Equal(share ? 2 : 1, result.Data.Buffers.Length - 2);
            result.Dispose();
            Assert.True(owner.IsFreed);
        }
    }

    [Fact]
    public void ManyBuffers_AreCopiedPastAHundred()
    {
        using NativeBinaryViewBuilder builder = new(StringViewType.Default);
        using BlockScratch scratch = new();
        using ArrowBlocks blocks = new();
        for (int i = 0; i < 130; i++)
        {
            using StringViewArray source = Strings(i, 1);
            blocks.Open([source], views: true);
            ColumnBlock block = blocks.Block(0, 0, 1, scratch);
            builder.AppendViews(block.As<Int128>(), default, block.DataBuffers, share: true);
            blocks.Open([]);
        }
        using StringViewArray result = (StringViewArray)builder.ExportArray();
        Assert.Equal(101, result.Data.Buffers.Length - 2);
        Assert.Equal(Enumerable.Range(0, 130).Select(static i => $"a string of its own, number {i}"), Enumerable.Range(0, 130).Select(i => result.GetString(i)));
    }

    /// <summary>What a null's view holds is not looked at, what lies past a short string goes, and a view outside its buffer is refused.</summary>
    [Fact]
    public unsafe void ViewsAppended_AreChecked()
    {
        byte[] text = "a text longer than twelve bytes"u8.ToArray();
        fixed (byte* bytes = text)
        {
            BytesBuffer[] buffers = [new(bytes, text.Length)];
            Int128 whole = NativeBinaryViewBuilder.View(text, 0, 0);
            using NativeBinaryViewBuilder builder = new(StringViewType.Default);
            Int128[] views = [NativeBinaryViewBuilder.View(text, 7, 99), whole, .. Enumerable.Range(0, 13).Select(static length => new Int128(ulong.MaxValue, 0xFFFF_FFFF_0000_0000 | (uint)length))];
            builder.AppendViews(views, (byte[])[0, .. Enumerable.Repeat((byte)1, 14)], buffers, share: true);
            using (StringViewArray result = (StringViewArray)builder.ExportArray())
            {
                Assert.True(result.IsNull(0));
                Assert.Equal(Int128.Zero, MemoryMarshal.Cast<byte, Int128>(result.Data.Buffers[1].Span)[0]);
                Assert.Equal("a text longer than twelve bytes", result.GetString(1));
                for (int length = 0; length <= 12; length++)
                    Assert.Equal(NativeBinaryViewBuilder.View(Enumerable.Repeat((byte)0xFF, length).ToArray(), 0, 0), MemoryMarshal.Cast<byte, Int128>(result.Data.Buffers[1].Span)[2 + length]);
            }
            foreach (Int128 outside in (Int128[])[NativeBinaryViewBuilder.View(text, 1, 0), NativeBinaryViewBuilder.View(text, -1, 0), NativeBinaryViewBuilder.View(text, 0, 1), NativeBinaryViewBuilder.View(text, 0, -1), whole | uint.MaxValue])
            {
                using NativeBinaryViewBuilder refusing = new(StringViewType.Default);
                Assert.Throws<InvalidDataException>(() => refusing.AppendViews([outside], default, buffers, share: true));
            }
        }
    }

    /// <summary>Views of several buffers by turns, those kept by a mask alone; one past its buffer is refused also after others of it.</summary>
    [Fact]
    public void ViewsKept_FollowTheirBuffers()
    {
        using BlockScratch scratch = new();
        using StringViewArray one = Strings(0, 100), other = Strings(100, 100);
        using ArrowBlocks blocks = new();
        blocks.Open([one, other], views: true);
        ColumnBlock a = blocks.Block(0, 0, 100, scratch), b = blocks.Block(1, 0, 100, scratch);
        ColumnBlock both = BlockKernels.Choose([0xF0F0_AAAA_FFFF_0001, 0x5_5555_5555], a, b, StorageType.Views, scratch);
        ulong[] keep = [0xFFFF_0F0F_FFFF_FFF7, 0xF_0F0F_FFFF];
        int[] kept = [.. Enumerable.Range(0, 100).Where(i => (keep[i >> 6] >> (i & 63) & 1) != 0)];
        string[] texts = [.. kept.Select(i => $"a string of its own, number {((i < 64 ? 0xF0F0_AAAA_FFFF_0001 >> i : 0x5_5555_5555UL >> (i - 64)) & 1) switch { 1 => i, _ => 100 + i }}")];
        foreach (bool share in (bool[])[true, false])
        {
            using NativeBinaryViewBuilder builder = new(StringViewType.Default);
            builder.AppendViews(both.As<Int128>(), keep, kept.Length, default, both.DataBuffers, share);
            using StringViewArray result = (StringViewArray)builder.ExportArray();
            Assert.Equal(share ? 2 : 1, result.Data.Buffers.Length - 2);
            Assert.Equal(texts, Enumerable.Range(0, kept.Length).Select(i => result.GetString(i)));
        }

        Int128 good = a.As<Int128>()[0];
        foreach (Int128 outside in (Int128[])[good | Int128.One << 126, good & ~((Int128)uint.MaxValue << 64) | (Int128)7 << 64, good | int.MaxValue - 1])
        {
            using NativeBinaryViewBuilder refusing = new(StringViewType.Default);
            Assert.Throws<InvalidDataException>(() => refusing.AppendViews([good, good, outside], default, a.DataBuffers, share: true));
        }
        using NativeBinaryViewBuilder wrong = new(StringViewType.Default);
        Assert.Throws<ArgumentException>(() => wrong.AppendViews(both.As<Int128>(), keep, kept.Length + 1, default, both.DataBuffers, true));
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
