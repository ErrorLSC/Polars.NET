using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="ArrowByteValues"/> reads what <see cref="ArrowBytes.Of"/> reads: every layout, whole and sliced, views
/// inline (up to 12 bytes, 12 included) and in data buffers (several, values switching between them); a pinned view
/// (<see cref="ArrowBytes.OfView"/>) likewise.
/// </summary>
public class ArrowByteValuesTests
{
    private static readonly string[] Texts = [.. Enumerable.Range(0, 200).Select(static i => (i % 3, i % 7) switch
    {
        (0, _) => $"short{i}",
        (_, 1) => $"twelve{i:D6}",
        _ => $"a value longer than twelve bytes {i}",
    })];

    public static TheoryData<string> Layouts => ["string", "large", "view", "views2", "binary", "fixed"];

    private static IArrowArray Array(string layout)
    {
        return layout switch
        {
            "string" => new StringArray.Builder().AppendRange(Texts).Build(),
            "large" => new LargeStringArray.Builder().AppendRange(Texts).Build(),
            "view" => new StringViewArray.Builder().AppendRange(Texts).Build(),
            "views2" => TwoBuffers(),
            "binary" => new BinaryArray.Builder().AppendRange(Texts.Select(static t => Encoding.UTF8.GetBytes(t))).Build(),
            _ => Fixed(),
        };

        // Views over two data buffers, values longer than 12 bytes taken from them in turn.
        static StringViewArray TwoBuffers()
        {
            byte[][] data = [[], []];
            byte[] views = new byte[16 * Texts.Length];
            for (int i = 0; i < Texts.Length; i++)
            {
                byte[] value = Encoding.UTF8.GetBytes(Texts[i]);
                Span<byte> view = views.AsSpan(16 * i, 16);
                BitConverter.TryWriteBytes(view, value.Length);
                if (value.Length <= 12)
                {
                    value.CopyTo(view[4..]);
                    continue;
                }
                int buffer = i % 2;
                value.AsSpan(0, 4).CopyTo(view[4..]);
                BitConverter.TryWriteBytes(view[8..], buffer);
                BitConverter.TryWriteBytes(view[12..], data[buffer].Length);
                data[buffer] = [.. data[buffer], .. value];
            }
            return new StringViewArray(new ArrayData(StringViewType.Default, Texts.Length, 0, 0,
                [ArrowBuffer.Empty, new ArrowBuffer(views), new ArrowBuffer(data[0]), new ArrowBuffer(data[1])]));
        }

        static FixedSizeBinaryArray Fixed()
        {
            byte[] bytes = [.. Enumerable.Range(0, Texts.Length).SelectMany(static i => BitConverter.GetBytes(i * 7919))];
            return new FixedSizeBinaryArray(new ArrayData(new FixedSizeBinaryType(4), Texts.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
        }
    }

    [Theory]
    [MemberData(nameof(Layouts))]
    public void Reads_every_value_as_ArrowBytes_reads_it(string layout)
    {
        IArrowArray whole = Array(layout);
        foreach (IArrowArray array in (IArrowArray[])[whole, ArrowArrayFactory.Slice(whole, 37, 100)])
        {
            var values = new ArrowByteValues(array);
            for (int i = 0; i < array.Length; i++) Assert.Equal(ArrowBytes.Of(array, i).ToArray(), values.Get(i).ToArray());
        }
    }

    [Theory]
    [InlineData("view")]
    [InlineData("views2")]
    public unsafe void A_pinned_view_reads_as_ArrowBytes_reads_it(string layout)
    {
        IArrowArray array = Array(layout);
        ArrowBuffer[] buffers = array.Data.Buffers;
        System.Buffers.MemoryHandle[] pins = [.. buffers.Skip(1).Select(static b => b.Memory.Pin())];
        try
        {
            nint[] data = [.. pins.Skip(1).Select(static p => (nint)p.Pointer)];
            byte* views = (byte*)pins[0].Pointer;
            for (int i = 0; i < array.Length; i++) Assert.Equal(ArrowBytes.Of(array, i).ToArray(), ArrowBytes.OfView(views + 16 * i, data).ToArray());
        }
        finally
        {
            foreach (System.Buffers.MemoryHandle pin in pins) pin.Dispose();
        }
    }

    [Fact]
    public void Other_arrays_are_refused()
    {
        IArrowArray ints = new Int32Array.Builder().Append(1).Build();
        Assert.Throws<NotSupportedException>(() => { _ = new ArrowByteValues(ints); });
    }
}
